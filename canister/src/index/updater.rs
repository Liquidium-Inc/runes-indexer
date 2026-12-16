use self::rune_updater::RuneUpdater;
use super::*;
use crate::index::reorg::Reorg;
use crate::into_usize::IntoUsize;
use crate::logs::{CRITICAL, INFO, WARNING};
use crate::timestamp;
use candid::Principal;
use ic_cdk_timers::TimerId;
use std::cell::Cell;
use std::collections::HashSet;
use std::time::Duration;

mod rune_updater;

pub(crate) struct BlockData {
  pub(crate) header: Header,
  pub(crate) txdata: Vec<(Transaction, Txid)>,
}

impl From<Block> for BlockData {
  fn from(block: Block) -> Self {
    BlockData {
      header: block.header,
      txdata: block
        .txdata
        .into_iter()
        .map(|transaction| {
          let txid = transaction.compute_txid();
          (transaction, txid)
        })
        .collect(),
    }
  }
}

/// How often the loop wakes up. Also the wait after a successful block.
const POLL_INTERVAL: Duration = Duration::from_secs(10);
/// Longest wait between retries after consecutive failures.
const MAX_RETRY_DELAY: Duration = Duration::from_secs(640);

thread_local! {
  /// The repeating timer that drives the loop. Repeating timers are rescheduled even when
  /// their callback traps, so a trap can't stop indexing.
  static LOOP_TIMER: RefCell<Option<TimerId>> = const { RefCell::new(None) };
  static SCHEDULER: RefCell<Scheduler> = RefCell::new(Scheduler::default());
  /// Bumped by every `start`, so an attempt from before a restart can't halt the new loop.
  static LOOP_GENERATION: Cell<u64> = const { Cell::new(0) };
}

pub(crate) fn retry_delay(consecutive_failures: u32) -> Duration {
  if consecutive_failures == 0 {
    return POLL_INTERVAL;
  }
  POLL_INTERVAL
    .saturating_mul(1 << consecutive_failures.min(6))
    .min(MAX_RETRY_DELAY)
}

fn nanos(d: Duration) -> u64 {
  d.as_nanos() as u64
}

/// Decides when an attempt may start. Times are IC nanoseconds.
#[derive(Default, Debug)]
pub(crate) struct Scheduler {
  failures: u32,
  next_attempt_at: u64,
  in_flight: bool,
}

impl Scheduler {
  /// Starts an attempt if none is running and the backoff has passed. The attempt counts
  /// as failed until `finish` says otherwise.
  pub(crate) fn begin(&mut self, now: u64) -> bool {
    if self.in_flight || now < self.next_attempt_at {
      return false;
    }
    self.in_flight = true;
    self.failures = self.failures.saturating_add(1);
    self.next_attempt_at = now.saturating_add(nanos(retry_delay(self.failures)));
    true
  }

  /// Ends an attempt that returned. The backoff runs from now, not from when it started.
  pub(crate) fn finish(&mut self, now: u64, succeeded: bool) {
    self.in_flight = false;
    if succeeded {
      self.failures = 0;
      self.next_attempt_at = 0;
    } else {
      self.next_attempt_at = now.saturating_add(nanos(retry_delay(self.failures)));
    }
  }

  /// Lets the next tick try right away, for a `start` after fixing what made attempts
  /// fail. A running attempt still blocks a second one.
  pub(crate) fn reset_backoff(&mut self) {
    self.failures = 0;
    self.next_attempt_at = 0;
  }

  /// Ends an attempt that trapped. Like a failed `finish`.
  pub(crate) fn release(&mut self, now: u64) {
    self.finish(now, false);
  }

  pub(crate) fn idle(&self) -> bool {
    !self.in_flight
  }

  pub(crate) fn retry_in(&self, now: u64) -> Duration {
    Duration::from_nanos(self.next_attempt_at.saturating_sub(now))
  }
}

/// Owns the running attempt. If the attempt traps in a call callback, ic-cdk drops the
/// task in the cleanup callback, which runs this `Drop` and frees the loop for the next
/// attempt. Only one attempt ever runs, so attempts never race each other.
struct Attempt {
  finished: bool,
}

impl Attempt {
  fn finish(mut self, succeeded: bool) {
    self.finished = true;
    SCHEDULER.with_borrow_mut(|s| s.finish(ic_cdk::api::time(), succeeded));
  }
}

impl Drop for Attempt {
  fn drop(&mut self) {
    if !self.finished {
      // ic0.time is available in the cleanup callback.
      let now = ic_cdk::api::time();
      let retry_in = SCHEDULER.with_borrow_mut(|s| {
        s.release(now);
        s.retry_in(now)
      });
      // The trap rolled back the attempt's own log entries, so this is its only record in /logs.
      log!(
        CRITICAL,
        "index attempt trapped (retrying in {}s)",
        retry_in.as_secs()
      );
    }
  }
}

/// Starts (or restarts) the index loop. There is only ever one loop timer; an attempt
/// already running carries on and keeps the loop to itself until it ends.
pub fn update_index(network: BitcoinNetwork, subscribers: Vec<Principal>) -> Result {
  stop_loop();
  LOOP_GENERATION.set(LOOP_GENERATION.get() + 1);
  SCHEDULER.with_borrow_mut(|s| s.reset_backoff());
  let id =
    ic_cdk_timers::set_timer_interval(POLL_INTERVAL, move || tick(network, subscribers.clone()));
  LOOP_TIMER.with(|t| *t.borrow_mut() = Some(id));
  Ok(())
}

fn stop_loop() {
  if let Some(id) = LOOP_TIMER.with(|t| t.borrow_mut().take()) {
    ic_cdk_timers::clear_timer(id);
  }
}

fn tick(network: BitcoinNetwork, subscribers: Vec<Principal>) {
  if is_shutting_down() {
    if SCHEDULER.with_borrow(|s| s.idle()) {
      log!(INFO, "shutting down index thread");
      stop_loop();
    }
    return;
  }

  if !SCHEDULER.with_borrow_mut(|s| s.begin(ic_cdk::api::time())) {
    return;
  }
  let attempt = Attempt { finished: false };
  let generation = LOOP_GENERATION.get();

  ic_cdk::spawn(async move {
    let outcome = index_next_block(network).await;
    // Notify before freeing the loop, so subscribers get each block before the next one
    // is indexed, in height order (as upstream). A slow subscriber delays indexing.
    if let Ok(Step::Indexed(block)) = &outcome {
      notify_subscribers(&subscribers, block).await;
    }
    attempt.finish(outcome.is_ok());
    match outcome {
      Ok(Step::Done | Step::Indexed(_)) => {}
      Ok(Step::Halt(reason)) => {
        log!(
          CRITICAL,
          "{reason}; indexing halted until a controller fixes this and calls start"
        );
        if LOOP_GENERATION.get() == generation {
          stop_loop();
        }
      }
      Err(e) => {
        let retry_in = SCHEDULER.with_borrow(|s| s.retry_in(ic_cdk::api::time()));
        log_critical_once(format!("{e:#} (retrying in {}s)", retry_in.as_secs()));
      }
    }
  });
}

fn log_critical_once(message: String) {
  let is_new_message = CRITICAL.with_borrow(|sink| {
    sink
      .iter()
      .last()
      .map_or(true, |entry| entry.message != message)
  });
  if is_new_message {
    log!(CRITICAL, "{}", message);
  }
}

enum Step {
  /// Nothing new to index, or a reorg was rolled back.
  Done,
  Indexed(IndexedBlock),
  /// Retrying cannot help; a controller has to act.
  Halt(String),
}

struct IndexedBlock {
  height: u32,
  hash: BlockHash,
  timestamp: u64,
  txids: Vec<String>,
}

async fn notify_subscribers(subscribers: &[Principal], block: &IndexedBlock) {
  for subscriber in subscribers.iter() {
    let _ = crate::notifier::notify_new_block(
      *subscriber,
      block.height,
      block.hash.to_string(),
      block.timestamp,
      block.txids.clone(),
    )
    .await;
    log!(
      INFO,
      "notified subscriber: {:?} with block_height: {:?} block_hash: {:?} block_timestamp: {:?}",
      subscriber.to_text(),
      block.height,
      block.hash,
      block.timestamp
    );
  }
}

async fn index_next_block(network: BitcoinNetwork) -> Result<Step> {
  let (height, index_prev_blockhash) = crate::index::next_block(network);

  // Upstream wrote these statistics before the block's first RPC call and the header only
  // at the end. An entry above the tip means a block was left partly applied; retrying
  // on top of it would count it twice. Restore a clean snapshot instead.
  if crate::index::mem_has_statistics_from(height) {
    return Ok(Step::Halt(format!(
      "block {height} was partly applied by an earlier version"
    )));
  }

  let Some(block_hash) = crate::bitcoin_api::get_block_hash(network, height)
    .await
    .map_err(|e| anyhow!("failed to get_block_hash at height {height}: {e:?}"))?
  else {
    return Ok(Step::Done);
  };

  let block = crate::rpc::get_block(block_hash)
    .await
    .map_err(|e| anyhow!("failed to get_block: {block_hash:?} error: {e:?}"))?;

  match Reorg::detect_reorg(
    network,
    index_prev_blockhash,
    block.header.prev_blockhash,
    height,
  )
  .await
  {
    Ok(()) => {}
    Err(reorg::Error::Recoverable { height, depth }) => {
      Reorg::handle_reorg(height, depth);
      return Ok(Step::Done);
    }
    Err(reorg::Error::Retry) => {
      return Err(anyhow!(
        "could not fetch a block hash while checking a reorg at height {height}"
      ));
    }
    Err(reorg::Error::Unrecoverable) => {
      return Ok(Step::Halt(format!(
        "unrecoverable reorg detected at height {height}"
      )));
    }
  }

  // All RPC calls the block needs happen here, before any state changes.
  let commit_lookup = AuthenticatedCommitLookup::new(
    RpcCommitProofSource {
      network,
      current_height: height,
      current_header: block.header,
    },
    height,
  );
  let commitments = prefetch_commitments(&commit_lookup, network, height, &block)
    .await
    .map_err(|e| anyhow!("failed to index_block at height {height}: {e:?}"))?;

  // From here to the end of index_block there is no await, so the IC commits the whole
  // block together with its header, or none of it if anything traps.
  let txids: Vec<String> = block
    .txdata
    .iter()
    .map(|(_, txid)| txid.to_string())
    .collect();
  let block_timestamp = block.header.time as u64;
  if let Err(e) = index_block(network, height, &block, commitments) {
    // Trapping rolls back every write of this block. The attempt is already counted as
    // failed and its guard frees the loop, so the next tick retries with backoff.
    ic_cdk::trap(&format!("failed to index_block at height {height}: {e:?}"));
  }
  Reorg::prune_change_record(network, height);

  Ok(Step::Indexed(IndexedBlock {
    height,
    hash: block_hash,
    timestamp: block_timestamp,
    txids,
  }))
}

fn bitcoin_network(network: BitcoinNetwork) -> bitcoin::Network {
  match network {
    BitcoinNetwork::Mainnet => bitcoin::Network::Bitcoin,
    BitcoinNetwork::Testnet => bitcoin::Network::Testnet4,
    BitcoinNetwork::Regtest => bitcoin::Network::Regtest,
  }
}

/// Upper bound on unique prior-output commitment lookups per block.
/// Well above the historic Runes launch peak (689 etchings in block 840,000) while
/// bounding per-block HTTPS outcall and cycle exposure.
const MAX_COMMITMENT_LOOKUPS_PER_BLOCK: usize = 2_048;

/// Looks up the output an etching's commit input spends.
pub(crate) trait CommitLookup {
  /// `None` if the output is not P2TR, otherwise the height of the block that confirmed it.
  async fn taproot_output_height(&self, outpoint: OutPoint) -> Result<Option<u32>>;
}

/// Supplies untrusted RPC data alongside IC-anchored canonical headers so
/// `AuthenticatedCommitLookup` can verify commitment prevouts cryptographically.
pub(crate) trait CommitProofSource {
  async fn raw_tx_and_block_hash(&self, txid: Txid) -> Result<(Vec<u8>, Option<BlockHash>)>;
  async fn claimed_block_height(&self, block_hash: BlockHash) -> Result<u32>;
  async fn canonical_block_header(&self, height: u32) -> Result<Option<Header>>;
  async fn tx_inclusion_proof(
    &self,
    txid: Txid,
    block_hash: BlockHash,
  ) -> Result<bitcoin::MerkleBlock>;
}

struct RpcCommitProofSource {
  network: BitcoinNetwork,
  current_height: u32,
  current_header: Header,
}

impl CommitProofSource for RpcCommitProofSource {
  async fn raw_tx_and_block_hash(&self, txid: Txid) -> Result<(Vec<u8>, Option<BlockHash>)> {
    let tx_info = crate::rpc::get_raw_transaction_info(&txid, None).await?;
    Ok((tx_info.hex, tx_info.blockhash))
  }

  async fn claimed_block_height(&self, block_hash: BlockHash) -> Result<u32> {
    let height = crate::rpc::get_block_header_info(&block_hash).await?.height;
    Ok(u32::try_from(height)?)
  }

  async fn canonical_block_header(&self, height: u32) -> Result<Option<Header>> {
    if height == self.current_height {
      return Ok(Some(self.current_header));
    }
    if let Some(header) = crate::index::mem_block_header(height) {
      return Ok(Some(header));
    }
    crate::bitcoin_api::get_block_header(self.network, height).await
  }

  async fn tx_inclusion_proof(
    &self,
    txid: Txid,
    block_hash: BlockHash,
  ) -> Result<bitcoin::MerkleBlock> {
    crate::rpc::get_tx_out_proof(&txid, &block_hash).await
  }
}

#[derive(Clone)]
struct VerifiedCommitTx {
  tx: Transaction,
  block_hash: Option<BlockHash>,
  verified_height: Option<u32>,
}

/// Verifies every commitment prevout against raw transaction bytes, an IC-anchored
/// canonical block header, and a Merkle inclusion proof. Caches verified transactions
/// by txid for the duration of a block.
pub(crate) struct AuthenticatedCommitLookup<S> {
  source: S,
  current_height: u32,
  tx_cache: RefCell<HashMap<Txid, VerifiedCommitTx>>,
}

impl<S> AuthenticatedCommitLookup<S> {
  pub(crate) fn new(source: S, current_height: u32) -> Self {
    Self {
      source,
      current_height,
      tx_cache: RefCell::new(HashMap::new()),
    }
  }
}

impl<S: CommitProofSource> CommitLookup for AuthenticatedCommitLookup<S> {
  async fn taproot_output_height(&self, outpoint: OutPoint) -> Result<Option<u32>> {
    let mut entry = {
      let cache = self.tx_cache.borrow();
      cache.get(&outpoint.txid).cloned()
    };

    if entry.is_none() {
      let (raw_tx, block_hash) = self.source.raw_tx_and_block_hash(outpoint.txid).await?;
      let tx: Transaction = bitcoin::consensus::deserialize(&raw_tx).map_err(|e| {
        anyhow!(
          "failed to deserialize raw commit transaction {}: {}",
          outpoint.txid,
          e
        )
      })?;
      let actual_txid = tx.compute_txid();
      if actual_txid != outpoint.txid {
        return Err(anyhow!(
          "RPC returned raw transaction {} for requested txid {}",
          actual_txid,
          outpoint.txid
        ));
      }
      // Reject 64-byte non-witness transactions to preclude Merkle leaf/node confusion (CVE-2017-12842).
      if tx.base_size() == 64 {
        return Err(anyhow!(
          "rejecting 64-byte base-size commit transaction {}",
          outpoint.txid
        ));
      }
      let new_entry = VerifiedCommitTx {
        tx,
        block_hash,
        verified_height: None,
      };
      self
        .tx_cache
        .borrow_mut()
        .insert(outpoint.txid, new_entry.clone());
      entry = Some(new_entry);
    }

    let entry = entry.unwrap();
    let output = entry
      .tx
      .output
      .get(outpoint.vout.into_usize())
      .ok_or_else(|| {
        anyhow!(
          "Transaction {} has no output {}",
          outpoint.txid,
          outpoint.vout
        )
      })?;

    if !output.script_pubkey.is_p2tr() {
      return Ok(None);
    }

    if let Some(verified_height) = entry.verified_height {
      return Ok(Some(verified_height));
    }

    let block_hash = entry.block_hash.ok_or_else(|| {
      log!(WARNING, "Transaction {} has no block hash", outpoint.txid);
      anyhow!("Transaction {} has no block hash", outpoint.txid)
    })?;

    let claimed_height = self.source.claimed_block_height(block_hash).await?;
    if claimed_height > self.current_height {
      return Err(anyhow!(
        "commit transaction {} claimed height {} is above block {}",
        outpoint.txid,
        claimed_height,
        self.current_height
      ));
    }

    let canonical_header = self
      .source
      .canonical_block_header(claimed_height)
      .await?
      .ok_or_else(|| {
        anyhow!(
          "canonical block header not found at height {} for commit tx {}",
          claimed_height,
          outpoint.txid
        )
      })?;

    if canonical_header.block_hash() != block_hash {
      return Err(anyhow!(
        "claimed block hash {} for tx {} does not match canonical block {} at height {}",
        block_hash,
        outpoint.txid,
        canonical_header.block_hash(),
        claimed_height
      ));
    }

    let merkle_block = self
      .source
      .tx_inclusion_proof(outpoint.txid, block_hash)
      .await?;

    if merkle_block.header != canonical_header {
      return Err(anyhow!(
        "merkle proof header does not match canonical header at height {} for tx {}",
        claimed_height,
        outpoint.txid
      ));
    }

    let mut matched_txids = Vec::new();
    let mut matched_indices = Vec::new();
    merkle_block
      .extract_matches(&mut matched_txids, &mut matched_indices)
      .map_err(|e| {
        anyhow!(
          "invalid merkle inclusion proof for tx {} in block {}: {}",
          outpoint.txid,
          block_hash,
          e
        )
      })?;

    if !matched_txids.contains(&outpoint.txid) {
      return Err(anyhow!(
        "merkle inclusion proof for block {} does not include tx {}",
        block_hash,
        outpoint.txid
      ));
    }

    if let Some(cached) = self.tx_cache.borrow_mut().get_mut(&outpoint.txid) {
      cached.verified_height = Some(claimed_height);
    }

    Ok(Some(claimed_height))
  }
}

/// Runs, for every etching in the block that could need it, the commitment check that
/// needs RPC calls. Reads state but never writes it. Keyed by transaction index.
pub(crate) async fn prefetch_commitments(
  lookup: &impl CommitLookup,
  network: BitcoinNetwork,
  height: u32,
  block: &BlockData,
) -> Result<HashMap<u32, bool>> {
  prefetch_commitments_with_limit(
    lookup,
    network,
    height,
    block,
    MAX_COMMITMENT_LOOKUPS_PER_BLOCK,
  )
  .await
}

async fn prefetch_commitments_with_limit(
  lookup: &impl CommitLookup,
  network: BitcoinNetwork,
  height: u32,
  block: &BlockData,
  max_lookups: usize,
) -> Result<HashMap<u32, bool>> {
  let minimum = Rune::minimum_at_height(bitcoin_network(network), Height(height));
  let mut commitments = HashMap::new();
  // Runes this block will etch. `etched` skips a later etching of the same name because
  // the rune exists by then, so its commitment is never needed.
  let mut etched_in_block = HashSet::new();
  let block_txids: HashSet<Txid> = block.txdata.iter().map(|(_, txid)| *txid).collect();
  let mut outpoint_cache: HashMap<OutPoint, Option<u32>> = HashMap::new();
  let mut lookups_performed: usize = 0;

  for (tx_index, (tx, _)) in block.txdata.iter().enumerate() {
    let rune = match Runestone::decipher(tx) {
      Some(Artifact::Runestone(runestone)) => runestone.etching.and_then(|etching| etching.rune),
      Some(Artifact::Cenotaph(cenotaph)) => cenotaph.etching,
      None => None,
    };

    let Some(rune) = rune else {
      continue;
    };

    // The checks `etched` makes before it needs the commitment. Runes are never removed
    // while a block is applied, so a rune that exists now also exists then.
    if rune < minimum
      || rune.is_reserved()
      || etched_in_block.contains(&rune.0)
      || crate::index::mem_get_rune_to_rune_id(rune.store()).is_some()
    {
      continue;
    }

    let commits = tx_commits_to_rune(
      lookup,
      height,
      tx,
      rune,
      &block_txids,
      &mut outpoint_cache,
      &mut lookups_performed,
      max_lookups,
    )
    .await?;
    if commits {
      etched_in_block.insert(rune.0);
    }
    commitments.insert(u32::try_from(tx_index).unwrap(), commits);
  }

  Ok(commitments)
}

fn tapscript_contains_commitment(tapscript: &bitcoin::Script, commitment: &[u8]) -> bool {
  for instruction in tapscript.instructions() {
    // ignore errors, since the extracted script may not be valid
    let Ok(instruction) = instruction else {
      break;
    };

    if instruction
      .push_bytes()
      .is_some_and(|pushbytes| pushbytes.as_bytes() == commitment)
    {
      return true;
    }
  }
  false
}

#[allow(clippy::too_many_arguments)]
async fn tx_commits_to_rune(
  lookup: &impl CommitLookup,
  height: u32,
  tx: &Transaction,
  rune: Rune,
  block_txids: &HashSet<Txid>,
  outpoint_cache: &mut HashMap<OutPoint, Option<u32>>,
  lookups_performed: &mut usize,
  max_lookups: usize,
) -> Result<bool> {
  const _: () = assert!(Runestone::COMMIT_CONFIRMATIONS > 1);
  let commitment = rune.commitment();

  for input in &tx.input {
    // extracting a tapscript does not indicate that the input being spent
    // was actually a taproot output. this is checked below, when we load the
    // output's entry from the database
    let Some(tapscript) = input.witness.tapscript() else {
      continue;
    };

    if !tapscript_contains_commitment(tapscript, &commitment) {
      continue;
    }

    // An output created in the current block has only 1 confirmation (< COMMIT_CONFIRMATIONS).
    if block_txids.contains(&input.previous_output.txid) {
      continue;
    }

    let commit_tx_height = if let Some(cached) = outpoint_cache.get(&input.previous_output) {
      *cached
    } else {
      if *lookups_performed >= max_lookups {
        return Err(anyhow!(
          "commitment lookup budget exceeded at height {} (limit {})",
          height,
          max_lookups
        ));
      }
      *lookups_performed += 1;
      let fetched = lookup.taproot_output_height(input.previous_output).await?;
      outpoint_cache.insert(input.previous_output, fetched);
      fetched
    };

    let Some(commit_tx_height) = commit_tx_height else {
      continue;
    };

    let confirmations = height.checked_sub(commit_tx_height).ok_or_else(|| {
      anyhow!("commit transaction at height {commit_tx_height} is above block {height}")
    })?
      + 1;

    if confirmations >= Runestone::COMMIT_CONFIRMATIONS as u32 {
      return Ok(true);
    }
  }

  Ok(false)
}

/// Applies one block. Synchronous on purpose: with no await inside, a trap anywhere in it
/// rolls back the whole block.
pub(crate) fn index_block(
  network: BitcoinNetwork,
  height: u32,
  block: &BlockData,
  commitments: HashMap<u32, bool>,
) -> Result<()> {
  log!(
    INFO,
    "Block {} at {} with {} transactions…",
    height,
    timestamp(block.header.time.into()),
    block.txdata.len()
  );

  let runes = crate::index::mem_statistic_runes();
  let reserved_runes = crate::index::mem_statistic_reserved_runes();

  if height % 10 == 0 {
    log!(
      INFO,
      "Index statistics at height {}: latest_block: {:?}, reserved_runes: {}, runes: {}, rune_to_rune_id: {}, rune_entry: {}, transaction_id_to_rune: {}, outpoint_to_rune_balances: {}, outpoint_to_height: {}",
      height,
      crate::index::mem_latest_block(),
      reserved_runes,
      runes,
      crate::index::mem_length_rune_to_rune_id(),
      crate::index::mem_length_rune_id_to_rune_entry(),
      crate::index::mem_length_transaction_id_to_rune(),
      crate::index::mem_length_outpoint_to_rune_balances(),
      crate::index::mem_length_outpoint_to_height(),
    );
  }

  // init statistic runes/reserved_runes for new height
  crate::index::mem_insert_statistic_runes(height, runes);
  crate::index::mem_insert_statistic_reserved_runes(height, reserved_runes);

  let mut rune_updater = RuneUpdater {
    block_time: block.header.time,
    burned: HashMap::new(),
    commitments,
    height,
    minimum: Rune::minimum_at_height(bitcoin_network(network), Height(height)),
    runes,
    change_record: ChangeRecord::new(),
  };

  for (i, (tx, txid)) in block.txdata.iter().enumerate() {
    rune_updater.index_runes(u32::try_from(i).unwrap(), tx, *txid)?;
  }

  rune_updater.update()?;

  crate::index::mem_insert_block_header(height, block.header.store());

  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::index::entry::RuneBalance;
  use bitcoin::{
    absolute::LockTime, block::Version, hashes::Hash, opcodes, script::Builder, transaction,
    Amount, CompactTarget, ScriptBuf, Sequence, TxIn, TxMerkleNode, TxOut, Witness,
  };
  use std::future::Future;
  use std::pin::pin;
  use std::sync::Arc;
  use std::task::{Context, Poll, Wake, Waker};

  const NETWORK: BitcoinNetwork = BitcoinNetwork::Mainnet;
  const HEIGHT: u32 = 840_010;
  const MINTED: RuneId = RuneId {
    block: 840_000,
    tx: 1,
  };
  const ETCHED: Rune = Rune(1_000_000_000_000_000_000);

  /// Polls `future` once. The lookups below never wait, so that's enough.
  fn poll_once<F: Future>(future: F) -> F::Output {
    // `Waker::noop` needs Rust 1.85; this repo is pinned to 1.83.
    struct Noop;
    impl Wake for Noop {
      fn wake(self: Arc<Self>) {}
    }
    let waker = Waker::from(Arc::new(Noop));
    match pin!(future).poll(&mut Context::from_waker(&waker)) {
      Poll::Ready(output) => output,
      Poll::Pending => panic!("lookup future did not complete"),
    }
  }

  struct FailingRpc;
  impl CommitLookup for FailingRpc {
    async fn taproot_output_height(&self, _: OutPoint) -> Result<Option<u32>> {
      Err(anyhow!("getrawtransaction: 502 Bad Gateway"))
    }
  }

  struct WorkingRpc;
  impl CommitLookup for WorkingRpc {
    async fn taproot_output_height(&self, _: OutPoint) -> Result<Option<u32>> {
      Ok(Some(HEIGHT - 10))
    }
  }

  fn outpoint(n: u8, vout: u32) -> OutPoint {
    OutPoint {
      txid: Txid::from_byte_array([n; 32]),
      vout,
    }
  }

  fn tx(inputs: Vec<TxIn>, runestone: Runestone) -> Transaction {
    Transaction {
      version: transaction::Version::TWO,
      lock_time: LockTime::ZERO,
      input: inputs,
      output: vec![
        TxOut {
          value: Amount::from_sat(546),
          script_pubkey: ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::all_zeros()),
        },
        TxOut {
          value: Amount::ZERO,
          script_pubkey: runestone.encipher(),
        },
      ],
    }
  }

  fn input(previous_output: OutPoint, witness: Witness) -> TxIn {
    TxIn {
      previous_output,
      script_sig: ScriptBuf::new(),
      sequence: Sequence::MAX,
      witness,
    }
  }

  /// State before the block: rune MINTED is open for minting, and `holder` holds 500 of it.
  fn seed(holder: OutPoint) {
    crate::index::mem_insert_rune_id_to_rune_entry(
      MINTED.store(),
      RuneEntry {
        block: MINTED.block,
        burned: 0,
        divisibility: 0,
        etching: Txid::all_zeros(),
        mints: 0,
        number: 1,
        premine: 0,
        spaced_rune: SpacedRune {
          rune: Rune(2_000_000_000_000_000_000),
          spacers: 0,
        },
        symbol: None,
        terms: Some(Terms {
          amount: Some(100),
          cap: Some(1_000),
          height: (None, None),
          offset: (None, None),
        }),
        timestamp: 0,
        turbo: false,
      },
    );
    crate::index::mem_insert_statistic_runes(HEIGHT - 1, 2);
    crate::index::mem_insert_outpoint_to_rune_balances(
      holder.store(),
      RuneBalances {
        balances: vec![RuneBalance {
          rune_id: MINTED,
          balance: 500,
        }],
      },
    );
    crate::index::mem_insert_outpoint_to_height(holder.store(), HEIGHT - 5);
  }

  /// The reporter's block: tx 0 mints and spends a rune outpoint, tx 1 etches a rune whose
  /// commitment check needs RPC. In the old code tx 0 was written before tx 1's RPC call.
  fn reporter_block(holder: OutPoint) -> BlockData {
    let mint = tx(
      vec![input(holder, Witness::new())],
      Runestone {
        mint: Some(MINTED),
        ..Default::default()
      },
    );
    let commitment = Builder::new()
      .push_slice(<&bitcoin::script::PushBytes>::try_from(ETCHED.commitment().as_slice()).unwrap())
      .push_opcode(opcodes::all::OP_DROP)
      .into_script();
    let etch = tx(
      vec![input(
        outpoint(9, 0),
        Witness::from_slice(&[commitment.as_bytes(), &[0xc0; 33]]),
      )],
      Runestone {
        etching: Some(Etching {
          rune: Some(ETCHED),
          ..Default::default()
        }),
        ..Default::default()
      },
    );
    BlockData::from(Block {
      header: Header {
        version: Version::ONE,
        prev_blockhash: BlockHash::all_zeros(),
        merkle_root: TxMerkleNode::all_zeros(),
        time: 1_700_000_000,
        bits: CompactTarget::from_consensus(0),
        nonce: 0,
      },
      txdata: vec![mint, etch],
    })
  }

  fn mints() -> u128 {
    crate::index::mem_get_rune_id_to_rune_entry(MINTED.store())
      .unwrap()
      .mints
  }

  fn balance(outpoint: OutPoint) -> Option<u128> {
    crate::index::mem_get_outpoint_to_rune_balances(outpoint.store())
      .map(|balances| balances.balances.iter().map(|b| b.balance).sum())
  }

  #[test]
  fn failed_rpc_leaves_state_untouched_and_retry_counts_the_block_once() {
    let holder = outpoint(7, 0);
    seed(holder);
    let block = reporter_block(holder);
    let mint_output = OutPoint {
      txid: block.txdata[0].1,
      vout: 0,
    };

    // First attempt: the etching's RPC lookup fails.
    let error = poll_once(prefetch_commitments(&FailingRpc, NETWORK, HEIGHT, &block));
    assert!(error.is_err());
    assert_eq!(
      mints(),
      0,
      "mint must not be counted before the block applies"
    );
    assert_eq!(
      balance(holder),
      Some(500),
      "spent outpoint must not be removed"
    );
    assert_eq!(balance(mint_output), None);
    assert_eq!(crate::index::mem_latest_block_height(), None);

    // Retry of the same height succeeds.
    let commitments =
      poll_once(prefetch_commitments(&WorkingRpc, NETWORK, HEIGHT, &block)).unwrap();
    assert_eq!(commitments, HashMap::from([(1, true)]));
    index_block(NETWORK, HEIGHT, &block, commitments).unwrap();

    assert_eq!(mints(), 1, "mint counted exactly once");
    assert_eq!(balance(holder), None);
    assert_eq!(balance(mint_output), Some(600));
    assert!(crate::index::mem_get_rune_to_rune_id(ETCHED.store()).is_some());
    assert_eq!(crate::index::mem_latest_block_height(), Some(HEIGHT));
  }

  #[test]
  fn prefetch_skips_runes_that_already_exist() {
    let holder = outpoint(7, 0);
    seed(holder);
    crate::index::mem_insert_rune_to_rune_id(ETCHED.store(), RuneId { block: 1, tx: 1 }.store());
    let block = reporter_block(holder);

    // No RPC call is made, so the failing lookup is never reached.
    let commitments =
      poll_once(prefetch_commitments(&FailingRpc, NETWORK, HEIGHT, &block)).unwrap();
    assert!(commitments.is_empty());
  }

  #[test]
  fn index_block_refuses_an_etching_without_its_commitment_check() {
    let holder = outpoint(7, 0);
    seed(holder);
    let block = reporter_block(holder);

    assert!(index_block(NETWORK, HEIGHT, &block, HashMap::new()).is_err());
  }

  #[test]
  fn retry_delay_backs_off_and_caps() {
    assert_eq!(retry_delay(0), Duration::from_secs(10));
    assert_eq!(retry_delay(1), Duration::from_secs(20));
    assert_eq!(retry_delay(3), Duration::from_secs(80));
    assert_eq!(retry_delay(6), MAX_RETRY_DELAY);
    assert_eq!(retry_delay(u32::MAX), MAX_RETRY_DELAY);
  }

  const SEC: u64 = 1_000_000_000;

  #[test]
  fn scheduler_runs_one_attempt_at_a_time_and_backs_off() {
    let mut s = Scheduler::default();
    assert!(s.begin(0));
    assert!(!s.begin(10 * SEC), "no second attempt while one is running");

    // A slow failure: the backoff runs from when it ended.
    s.finish(45 * SEC, false);
    assert!(!s.begin(60 * SEC), "backoff after one failure is 20 s");
    assert!(s.begin(65 * SEC));
    s.finish(65 * SEC, false);
    assert!(!s.begin(100 * SEC), "40 s after two failures");
    assert!(s.begin(105 * SEC));

    s.finish(105 * SEC, true);
    assert!(s.begin(105 * SEC), "success clears the backoff");
  }

  #[test]
  fn scheduler_after_a_trapped_attempt_still_backs_off() {
    let mut s = Scheduler::default();
    assert!(s.begin(0));
    s.release(45 * SEC); // trapped after 45 s: its guard was dropped in cleanup
    assert!(s.idle());
    assert!(!s.begin(60 * SEC), "backoff runs from the trap");
    assert!(s.begin(65 * SEC));
  }

  #[test]
  fn scheduler_reset_backoff_retries_at_once_but_keeps_a_running_attempt() {
    let mut s = Scheduler::default();
    for i in 0..6 {
      let now = s.next_attempt_at;
      assert!(s.begin(now));
      s.finish(now + i, false);
    }
    let now = s.next_attempt_at - SEC;
    assert!(!s.begin(now), "deep in backoff");
    s.reset_backoff();
    assert!(s.begin(now), "start clears the backoff");
    s.reset_backoff();
    assert!(!s.begin(now), "a running attempt still blocks a second one");
    s.finish(now, false);
    assert_eq!(
      s.retry_in(now),
      retry_delay(0),
      "failure after a reset backs off from scratch"
    );
  }

  #[test]
  fn prefetch_does_not_check_a_name_already_etched_earlier_in_the_block() {
    let holder = outpoint(7, 0);
    seed(holder);
    let mut block = reporter_block(holder);
    let mut duplicate = block.txdata[1].0.clone();
    duplicate.input[0].previous_output = outpoint(8, 0);
    let txid = duplicate.compute_txid();
    block.txdata.push((duplicate, txid));

    struct OnlyFirst;
    impl CommitLookup for OnlyFirst {
      async fn taproot_output_height(&self, outpoint: OutPoint) -> Result<Option<u32>> {
        if outpoint.txid == Txid::from_byte_array([9; 32]) {
          Ok(Some(HEIGHT - 10))
        } else {
          Err(anyhow!("lookup for the duplicate must not happen"))
        }
      }
    }

    let commitments = poll_once(prefetch_commitments(&OnlyFirst, NETWORK, HEIGHT, &block)).unwrap();
    assert_eq!(commitments, HashMap::from([(1, true)]));
    index_block(NETWORK, HEIGHT, &block, commitments).unwrap();
    assert_eq!(
      crate::index::mem_get_rune_to_rune_id(ETCHED.store()).map(RuneId::load),
      Some(RuneId {
        block: HEIGHT.into(),
        tx: 1
      })
    );
  }

  #[test]
  fn statistics_above_the_tip_mark_a_partly_applied_block() {
    // Rows at or below the tip are normal.
    crate::index::mem_insert_statistic_runes(HEIGHT - 1, 1);
    crate::index::mem_insert_statistic_reserved_runes(HEIGHT - 1, 1);
    assert!(!crate::index::mem_has_statistics_from(HEIGHT));
    // What upstream left behind when a block failed after its first RPC call.
    crate::index::mem_insert_statistic_reserved_runes(HEIGHT + 1, 2);
    assert!(crate::index::mem_has_statistics_from(HEIGHT));
    crate::index::mem_remove_statistic_reserved_runes(HEIGHT + 1);
    crate::index::mem_insert_statistic_runes(HEIGHT, 2);
    assert!(crate::index::mem_has_statistics_from(HEIGHT));
  }

  fn p2tr_script() -> ScriptBuf {
    let mut bytes = Vec::with_capacity(34);
    bytes.push(0x51); // OP_1
    bytes.push(0x20); // PUSHBYTES_32
    bytes.extend_from_slice(&[0x11; 32]);
    let script = ScriptBuf::from_bytes(bytes);
    assert!(script.is_p2tr());
    script
  }

  fn p2wpkh_script() -> ScriptBuf {
    ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::all_zeros())
  }

  fn commit_tx(seed: u8, outputs: Vec<ScriptBuf>) -> Transaction {
    Transaction {
      version: transaction::Version::TWO,
      lock_time: LockTime::ZERO,
      input: vec![input(outpoint(seed, 0), Witness::new())],
      output: outputs
        .into_iter()
        .map(|script_pubkey| TxOut {
          value: Amount::from_sat(1_000),
          script_pubkey,
        })
        .collect(),
    }
  }

  fn block_containing(txs: Vec<Transaction>, nonce: u32) -> Block {
    let mut block = Block {
      header: Header {
        version: Version::ONE,
        prev_blockhash: BlockHash::all_zeros(),
        merkle_root: TxMerkleNode::all_zeros(),
        time: 1_700_000_000,
        bits: CompactTarget::from_consensus(0),
        nonce,
      },
      txdata: txs,
    };
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    block
  }

  struct MockProofSource {
    raw_txs: HashMap<Txid, (Vec<u8>, Option<BlockHash>)>,
    claimed_heights: HashMap<BlockHash, u32>,
    canonical_headers: HashMap<u32, Header>,
    proofs: HashMap<(Txid, BlockHash), bitcoin::MerkleBlock>,
    raw_tx_calls: Cell<usize>,
    header_calls: Cell<usize>,
    proof_calls: Cell<usize>,
  }

  impl MockProofSource {
    fn new() -> Self {
      Self {
        raw_txs: HashMap::new(),
        claimed_heights: HashMap::new(),
        canonical_headers: HashMap::new(),
        proofs: HashMap::new(),
        raw_tx_calls: Cell::new(0),
        header_calls: Cell::new(0),
        proof_calls: Cell::new(0),
      }
    }

    fn insert_genuine(&mut self, height: u32, block: &Block, tx: &Transaction) {
      let txid = tx.compute_txid();
      let block_hash = block.block_hash();
      let raw = bitcoin::consensus::serialize(tx);
      let proof = bitcoin::MerkleBlock::from_block_with_predicate(block, |id| *id == txid);
      self.raw_txs.insert(txid, (raw, Some(block_hash)));
      self.claimed_heights.insert(block_hash, height);
      self.canonical_headers.insert(height, block.header);
      self.proofs.insert((txid, block_hash), proof);
    }
  }

  impl CommitProofSource for MockProofSource {
    async fn raw_tx_and_block_hash(&self, txid: Txid) -> Result<(Vec<u8>, Option<BlockHash>)> {
      self.raw_tx_calls.set(self.raw_tx_calls.get() + 1);
      self
        .raw_txs
        .get(&txid)
        .cloned()
        .ok_or_else(|| anyhow!("missing mock raw tx {txid}"))
    }

    async fn claimed_block_height(&self, block_hash: BlockHash) -> Result<u32> {
      self
        .claimed_heights
        .get(&block_hash)
        .copied()
        .ok_or_else(|| anyhow!("missing mock claimed height for {block_hash}"))
    }

    async fn canonical_block_header(&self, height: u32) -> Result<Option<Header>> {
      self.header_calls.set(self.header_calls.get() + 1);
      Ok(self.canonical_headers.get(&height).copied())
    }

    async fn tx_inclusion_proof(
      &self,
      txid: Txid,
      block_hash: BlockHash,
    ) -> Result<bitcoin::MerkleBlock> {
      self.proof_calls.set(self.proof_calls.get() + 1);
      self
        .proofs
        .get(&(txid, block_hash))
        .cloned()
        .ok_or_else(|| anyhow!("missing mock merkle proof for {txid} in {block_hash}"))
    }
  }

  #[test]
  fn authenticated_lookup_accepts_genuine_mature_p2tr_and_caches_by_txid() {
    let tx = commit_tx(1, vec![p2tr_script(), p2tr_script()]);
    let txid = tx.compute_txid();
    let other = commit_tx(2, vec![p2wpkh_script()]);
    let block = block_containing(vec![other, tx.clone()], 1);
    let commit_height = HEIGHT - 6;

    let mut source = MockProofSource::new();
    source.insert_genuine(commit_height, &block, &tx);
    let lookup = AuthenticatedCommitLookup::new(source, HEIGHT);

    let h0 = poll_once(lookup.taproot_output_height(OutPoint { txid, vout: 0 })).unwrap();
    let h1 = poll_once(lookup.taproot_output_height(OutPoint { txid, vout: 1 })).unwrap();
    assert_eq!(h0, Some(commit_height));
    assert_eq!(h1, Some(commit_height));
    assert_eq!(lookup.source.raw_tx_calls.get(), 1);
    assert_eq!(lookup.source.header_calls.get(), 1);
    assert_eq!(lookup.source.proof_calls.get(), 1);
  }

  #[test]
  fn authenticated_lookup_rejects_mismatched_txid_and_non_p2tr_output() {
    let real_non_p2tr = commit_tx(3, vec![p2wpkh_script()]);
    let real_txid = real_non_p2tr.compute_txid();
    let forged_p2tr = commit_tx(4, vec![p2tr_script()]);
    let block = block_containing(vec![forged_p2tr.clone()], 2);

    // Case 1: RPC substitutes a different P2TR raw tx for the requested outpoint txid.
    let mut forged_source = MockProofSource::new();
    forged_source.raw_txs.insert(
      real_txid,
      (
        bitcoin::consensus::serialize(&forged_p2tr),
        Some(block.block_hash()),
      ),
    );
    let lookup = AuthenticatedCommitLookup::new(forged_source, HEIGHT);
    let err = poll_once(lookup.taproot_output_height(OutPoint {
      txid: real_txid,
      vout: 0,
    }))
    .unwrap_err();
    assert!(
      err.to_string().contains("for requested txid"),
      "{err}"
    );

    // Case 2: Raw tx matches txid, but output is P2WPKH (not P2TR) -> returns Ok(None).
    let mut non_p2tr_source = MockProofSource::new();
    let real_block = block_containing(vec![real_non_p2tr.clone()], 3);
    non_p2tr_source.insert_genuine(HEIGHT - 10, &real_block, &real_non_p2tr);
    let lookup = AuthenticatedCommitLookup::new(non_p2tr_source, HEIGHT);
    let res = poll_once(lookup.taproot_output_height(OutPoint {
      txid: real_txid,
      vout: 0,
    }))
    .unwrap();
    assert_eq!(res, None);
    assert_eq!(lookup.source.proof_calls.get(), 0);
  }

  #[test]
  fn authenticated_lookup_rejects_forged_height_and_forged_inclusion_proof() {
    let tx = commit_tx(5, vec![p2tr_script()]);
    let txid = tx.compute_txid();
    let real_block = block_containing(vec![tx.clone()], 10);
    let older_block = block_containing(vec![commit_tx(6, vec![p2wpkh_script()])], 11);

    // Case 1: RPC claims an older height whose canonical IC header has a different block hash.
    let mut forged_height = MockProofSource::new();
    forged_height.insert_genuine(HEIGHT - 2, &real_block, &tx);
    forged_height
      .claimed_heights
      .insert(real_block.block_hash(), HEIGHT - 20);
    forged_height
      .canonical_headers
      .insert(HEIGHT - 20, older_block.header);
    let lookup = AuthenticatedCommitLookup::new(forged_height, HEIGHT);
    let err = poll_once(lookup.taproot_output_height(OutPoint { txid, vout: 0 })).unwrap_err();
    assert!(
      err.to_string().contains("does not match canonical block"),
      "{err}"
    );

    // Case 2: RPC points to an older canonical block that does not actually contain `tx`.
    let mut forged_proof = MockProofSource::new();
    forged_proof.raw_txs.insert(
      txid,
      (
        bitcoin::consensus::serialize(&tx),
        Some(older_block.block_hash()),
      ),
    );
    forged_proof
      .claimed_heights
      .insert(older_block.block_hash(), HEIGHT - 20);
    forged_proof
      .canonical_headers
      .insert(HEIGHT - 20, older_block.header);
    forged_proof.proofs.insert(
      (txid, older_block.block_hash()),
      bitcoin::MerkleBlock::from_block_with_predicate(&older_block, |_| true),
    );
    let lookup = AuthenticatedCommitLookup::new(forged_proof, HEIGHT);
    let err = poll_once(lookup.taproot_output_height(OutPoint { txid, vout: 0 })).unwrap_err();
    assert!(err.to_string().contains("does not include tx"), "{err}");

    // Case 3: Claimed height is above current block height.
    let mut future_height = MockProofSource::new();
    future_height.insert_genuine(HEIGHT + 1, &real_block, &tx);
    let lookup = AuthenticatedCommitLookup::new(future_height, HEIGHT);
    let err = poll_once(lookup.taproot_output_height(OutPoint { txid, vout: 0 })).unwrap_err();
    assert!(err.to_string().contains("is above block"), "{err}");
  }

  fn repeated_push_etch_block(prev: OutPoint, repeats: usize) -> BlockData {
    let mut builder = Builder::new();
    let commit = ETCHED.commitment();
    let push = <&bitcoin::script::PushBytes>::try_from(commit.as_slice()).unwrap();
    for _ in 0..repeats {
      builder = builder.push_slice(push).push_opcode(opcodes::all::OP_DROP);
    }
    let tapscript = builder.into_script();
    let etch = tx(
      vec![input(
        prev,
        Witness::from_slice(&[tapscript.as_bytes(), &[0xc0; 33]]),
      )],
      Runestone {
        etching: Some(Etching {
          rune: Some(ETCHED),
          ..Default::default()
        }),
        ..Default::default()
      },
    );
    BlockData::from(Block {
      header: Header {
        version: Version::ONE,
        prev_blockhash: BlockHash::all_zeros(),
        merkle_root: TxMerkleNode::all_zeros(),
        time: 1_700_000_000,
        bits: CompactTarget::from_consensus(0),
        nonce: 0,
      },
      txdata: vec![etch],
    })
  }

  struct CountingRpc {
    result: Option<u32>,
    calls: Cell<usize>,
  }

  impl CommitLookup for CountingRpc {
    async fn taproot_output_height(&self, _: OutPoint) -> Result<Option<u32>> {
      self.calls.set(self.calls.get() + 1);
      Ok(self.result)
    }
  }

  #[test]
  fn repeated_commitment_pushes_on_immature_or_non_p2tr_input_lookup_once() {
    let block = repeated_push_etch_block(outpoint(42, 0), 50);

    // Immature P2TR output (2 confirmations < 6): must trigger only 1 lookup.
    let immature = CountingRpc {
      result: Some(HEIGHT - 1),
      calls: Cell::new(0),
    };
    let commitments = poll_once(prefetch_commitments(&immature, NETWORK, HEIGHT, &block)).unwrap();
    assert_eq!(commitments, HashMap::from([(0, false)]));
    assert_eq!(immature.calls.get(), 1);

    // Non-P2TR output: must trigger only 1 lookup.
    let non_p2tr = CountingRpc {
      result: None,
      calls: Cell::new(0),
    };
    let commitments = poll_once(prefetch_commitments(&non_p2tr, NETWORK, HEIGHT, &block)).unwrap();
    assert_eq!(commitments, HashMap::from([(0, false)]));
    assert_eq!(non_p2tr.calls.get(), 1);
  }

  #[test]
  fn same_block_prevout_skips_commitment_lookup() {
    let parent = commit_tx(55, vec![p2tr_script()]);
    let parent_txid = parent.compute_txid();
    let mut block = repeated_push_etch_block(
      OutPoint {
        txid: parent_txid,
        vout: 0,
      },
      5,
    );
    block.txdata.insert(0, (parent, parent_txid));

    let rpc = CountingRpc {
      result: Some(HEIGHT - 10),
      calls: Cell::new(0),
    };
    let commitments = poll_once(prefetch_commitments(&rpc, NETWORK, HEIGHT, &block)).unwrap();
    assert_eq!(commitments, HashMap::from([(1, false)]));
    assert_eq!(rpc.calls.get(), 0);
  }

  #[test]
  fn prefetch_enforces_per_block_commitment_lookup_budget() {
    let commit = ETCHED.commitment();
    let push = <&bitcoin::script::PushBytes>::try_from(commit.as_slice()).unwrap();
    let tapscript = Builder::new()
      .push_slice(push)
      .push_opcode(opcodes::all::OP_DROP)
      .into_script();
    let witness = Witness::from_slice(&[tapscript.as_bytes(), &[0xc0; 33]]);
    let etch = tx(
      vec![
        input(outpoint(10, 0), witness.clone()),
        input(outpoint(11, 0), witness.clone()),
        input(outpoint(12, 0), witness),
      ],
      Runestone {
        etching: Some(Etching {
          rune: Some(ETCHED),
          ..Default::default()
        }),
        ..Default::default()
      },
    );
    let block = BlockData::from(Block {
      header: Header {
        version: Version::ONE,
        prev_blockhash: BlockHash::all_zeros(),
        merkle_root: TxMerkleNode::all_zeros(),
        time: 1_700_000_000,
        bits: CompactTarget::from_consensus(0),
        nonce: 0,
      },
      txdata: vec![etch],
    });

    let immature = CountingRpc {
      result: Some(HEIGHT - 1),
      calls: Cell::new(0),
    };
    let err = poll_once(prefetch_commitments_with_limit(
      &immature, NETWORK, HEIGHT, &block, 2,
    ))
    .unwrap_err();
    assert_eq!(immature.calls.get(), 2);
    assert!(
      err
        .to_string()
        .contains("commitment lookup budget exceeded"),
      "{err}"
    );
  }
}
