use super::Result;
use crate::logs::{DEBUG, ERROR};
use anyhow::anyhow;
use bitcoin::{consensus::encode, Block};
use bitcoin::{BlockHash, Txid};
use bitcoincore_rpc_json::{GetBlockHeaderResult, GetRawTransactionResult};
use candid::Principal;
use ic_canister_log::log;
use ic_cdk::api::call::RejectionCode;
use ic_cdk::api::management_canister::http_request::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::future::Future;

lazy_static::lazy_static! {
  static ref ESSENTIAL_HEADERS: std::collections::HashSet<String> = {
    let mut set = std::collections::HashSet::new();
    set.insert("content-length".to_string());
    set.insert("content-range".to_string());
    set
  };
}

pub fn should_keep(header: &str) -> bool {
  let h = header.to_ascii_lowercase();
  ESSENTIAL_HEADERS.contains(&h)
}

#[derive(Serialize, Debug)]
struct Payload {
  pub jsonrpc: &'static str,
  pub id: &'static str,
  pub method: &'static str,
  pub params: serde_json::Value,
}

#[derive(Deserialize, Serialize, Debug)]
struct Reply<R> {
  #[allow(dead_code)]
  pub id: String,
  pub error: Option<ErrorMsg>,
  pub result: Option<R>,
}

#[derive(Deserialize, Serialize, Debug)]
struct ErrorMsg {
  #[allow(dead_code)]
  code: i64,
  message: String,
}

const MAX_RESPONSE_BYTES: u64 = 1_999_000;
const RESPONSE_OVERHEAD_BYTES: u64 = 999;
// Raw `getblock` (verbosity 0) hex is at most ~8 MB for a 4 MWU Bitcoin block.
const MAX_BLOCK_RPC_RESPONSE_BYTES: u64 = 10_000_000;
// Verbose `getrawtransaction` hex-encodes witness bytes twice (`hex` and `vin[].txinwitness`)
// and expands many-output txs into JSON, reaching ~17-22 MB for worst-case 4 MWU txs.
const MAX_RAW_TX_RPC_RESPONSE_BYTES: u64 = 24_000_000;
const MAX_HEADER_RPC_RESPONSE_BYTES: u64 = 4_096;
const MAX_HASH_RPC_RESPONSE_BYTES: u64 = 1_024;
const MAX_BLOCK_RPC_REQUESTS: usize = 12;
const MAX_RAW_TX_RPC_REQUESTS: usize = 20;
const MAX_HEADER_RPC_REQUESTS: usize = 4;
const MAX_HASH_RPC_REQUESTS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ContentRange {
  start: u64,
  end: u64,
  total: u64,
}

#[derive(Clone, Copy, Debug)]
struct RpcBudget {
  initial_range_bytes: u64,
  max_total_bytes: u64,
  max_requests: usize,
  max_cycles: u128,
}

impl RpcBudget {
  fn new(
    initial_range_bytes: u64,
    max_total_bytes: u64,
    max_requests: usize,
    subnet_nodes: u64,
  ) -> Self {
    let max_chunk_bytes = max_total_bytes.min(MAX_RESPONSE_BYTES);
    let single_chunk_cycles = estimate_cycles(
      1_024,
      max_chunk_bytes.saturating_add(RESPONSE_OVERHEAD_BYTES),
      subnet_nodes,
    );
    // Room for `max_requests` chunks plus a full retry sequence (up to 4 attempts).
    let max_cycles = single_chunk_cycles.saturating_mul((max_requests as u128).saturating_add(4));
    Self {
      initial_range_bytes,
      max_total_bytes,
      max_requests,
      max_cycles,
    }
  }
}

fn parse_ascii_u64(part: &str) -> Option<u64> {
  if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  part.parse::<u64>().ok()
}

fn parse_content_range(value: &str) -> Result<ContentRange> {
  let rest = value
    .trim()
    .strip_prefix("bytes ")
    .ok_or_else(|| anyhow!("invalid Content-Range unit: {:?}", value))?;
  let (range_part, total_part) = rest
    .split_once('/')
    .ok_or_else(|| anyhow!("missing total in Content-Range: {:?}", value))?;
  let (start_part, end_part) = range_part
    .split_once('-')
    .ok_or_else(|| anyhow!("missing range bounds in Content-Range: {:?}", value))?;
  let start = parse_ascii_u64(start_part)
    .ok_or_else(|| anyhow!("invalid Content-Range start: {:?}", value))?;
  let end =
    parse_ascii_u64(end_part).ok_or_else(|| anyhow!("invalid Content-Range end: {:?}", value))?;
  let total = parse_ascii_u64(total_part)
    .ok_or_else(|| anyhow!("invalid Content-Range total: {:?}", value))?;

  if total == 0 || start > end || end >= total {
    return Err(anyhow!("invalid Content-Range bounds: {:?}", value));
  }

  Ok(ContentRange { start, end, total })
}

fn extract_content_range(headers: &[HttpHeader]) -> Result<ContentRange> {
  let mut matches = headers
    .iter()
    .filter(|h| h.name.eq_ignore_ascii_case("Content-Range"));
  let header = matches
    .next()
    .ok_or_else(|| anyhow!("missing Content-Range header on 206 response"))?;
  if matches.next().is_some() {
    return Err(anyhow!("multiple Content-Range headers on 206 response"));
  }
  parse_content_range(&header.value)
}

/// Computes the next inclusive `[start, end]` range after receiving bytes through `end`
/// out of `total` bytes. Returns `None` once all bytes have been received (`end + 1 == total`).
/// Equal endpoints `(k, k)` are a valid one-byte inclusive range.
fn next_range(end: u64, total: u64, limit: u64) -> Option<(u64, u64)> {
  if limit == 0 {
    return None;
  }
  let start = end.checked_add(1)?;
  if start >= total {
    return None;
  }
  let end = start.saturating_add(limit - 1).min(total - 1);
  Some((start, end))
}

fn partial_request(
  url: impl ToString,
  endpoint: &'static str,
  params: impl Into<serde_json::Value>,
  range: (u64, u64),
  subnet_nodes: u64,
  canister_id: Principal,
) -> Result<(CanisterHttpRequestArgument, u128)> {
  let chunk_bytes = range
    .1
    .checked_sub(range.0)
    .and_then(|d| d.checked_add(1))
    .ok_or_else(|| anyhow!("invalid byte range: {}-{}", range.0, range.1))?;
  let max_response_bytes = chunk_bytes
    .checked_add(RESPONSE_OVERHEAD_BYTES)
    .ok_or_else(|| anyhow!("byte range overflow: {}-{}", range.0, range.1))?;
  let payload = Payload {
    jsonrpc: "1.0",
    id: "btc0",
    method: endpoint,
    params: params.into(),
  };
  let body = serde_json::to_vec(&payload)?;
  let mut hasher = Sha256::new();
  hasher.update(&body);
  hasher.update(range.0.to_le_bytes());
  hasher.update(range.1.to_le_bytes());
  let uniq: [u8; 32] = hasher.finalize().into();
  let uniq = hex::encode(&uniq[0..16]);
  let cycles = estimate_cycles(body.len() as u64 + 512, max_response_bytes, subnet_nodes);
  Ok((
    CanisterHttpRequestArgument {
      url: url.to_string(),
      method: HttpMethod::POST,
      body: Some(body),
      max_response_bytes: Some(max_response_bytes),
      transform: Some(TransformContext {
        function: TransformFunc(candid::Func {
          principal: canister_id,
          method: "rpc_transform".to_string(),
        }),
        context: vec![],
      }),
      headers: vec![
        HttpHeader {
          name: "Content-Type".to_string(),
          value: "application/json".to_string(),
        },
        HttpHeader {
          name: "Idempotency-Key".to_string(),
          value: uniq.clone(),
        },
        HttpHeader {
          name: "X-Cloud-Trace-Context".to_string(),
          value: uniq,
        },
        HttpHeader {
          name: "Range".to_string(),
          value: format!("bytes={}-{}", range.0, range.1),
        },
      ],
    },
    cycles,
  ))
}

pub(crate) fn estimate_cycles(req_len: u64, rsp_len: u64, n: u64) -> u128 {
  (3_000_000 + 60_000 * n as u128 + 400 * req_len as u128 + 800 * rsp_len as u128) * n as u128
}

async fn make_single_request_with<F, Fut>(
  args: CanisterHttpRequestArgument,
  estimate_cycle: u128,
  total_cycles: &mut u128,
  max_cycles: u128,
  send: &mut F,
) -> Result<HttpResponse>
where
  F: FnMut(CanisterHttpRequestArgument, u128) -> Fut,
  Fut: Future<Output = std::result::Result<HttpResponse, (RejectionCode, String)>>,
{
  let mut retry = 0;
  let mut cycles = estimate_cycle;
  loop {
    let next_total = total_cycles
      .checked_add(cycles)
      .ok_or_else(|| anyhow!("rpc cycle budget overflow"))?;
    if next_total > max_cycles {
      return Err(anyhow!(
        "rpc cycle budget exceeded: {} > {}",
        next_total,
        max_cycles
      ));
    }
    *total_cycles = next_total;

    match send(args.clone(), cycles).await {
      Ok(response) => return Ok(response),
      Err((code, e)) => {
        retry += 1;
        cycles = cycles.saturating_add(cycles / 10);
        if retry > 3 {
          log!(
            ERROR,
            "rpc error: {:?} => {}; won't retry(exceeds retry limit)",
            code,
            e
          );
          break Err(anyhow!("make_single_request: retry limit exceeded {}", e));
        }
        log!(
          ERROR,
          "rpc error: {:?} => {}; will retry with extra {} cycles",
          code,
          e,
          cycles
        );
      }
    }
  }
}

async fn make_rpc_with_transport<R, F, Fut>(
  url: impl ToString,
  endpoint: &'static str,
  params: impl Into<serde_json::Value> + Clone,
  budget: RpcBudget,
  subnet_nodes: u64,
  canister_id: Principal,
  mut send: F,
) -> Result<R>
where
  R: for<'a> Deserialize<'a> + std::fmt::Debug,
  F: FnMut(CanisterHttpRequestArgument, u128) -> Fut,
  Fut: Future<Output = std::result::Result<HttpResponse, (RejectionCode, String)>>,
{
  if budget.initial_range_bytes == 0 || budget.max_total_bytes == 0 || budget.max_requests == 0 {
    return Err(anyhow!("invalid RPC budget for {}", endpoint));
  }

  let initial_span = budget
    .initial_range_bytes
    .min(budget.max_total_bytes)
    .min(MAX_RESPONSE_BYTES);
  let mut range = (0, initial_span - 1);
  let mut buf = Vec::<u8>::with_capacity(initial_span as usize);
  let mut expected_total: Option<u64> = None;
  let mut request_count: usize = 0;
  let mut total_cycles: u128 = 0;

  loop {
    if request_count >= budget.max_requests {
      return Err(anyhow!(
        "rpc {} exceeded max range requests ({})",
        endpoint,
        budget.max_requests
      ));
    }
    request_count += 1;

    let (args, cycles) = partial_request(
      url.to_string(),
      endpoint,
      params.clone(),
      range,
      subnet_nodes,
      canister_id,
    )?;
    let response = make_single_request_with(
      args,
      cycles,
      &mut total_cycles,
      budget.max_cycles,
      &mut send,
    )
    .await?;

    if response.status == 200u32 {
      if expected_total.is_some() || !buf.is_empty() {
        return Err(anyhow!(
          "rpc {} returned HTTP 200 after partial 206 response",
          endpoint
        ));
      }
      if response.body.len() as u64 > budget.max_total_bytes {
        return Err(anyhow!(
          "rpc {} response length {} exceeds limit {}",
          endpoint,
          response.body.len(),
          budget.max_total_bytes
        ));
      }
      buf.extend_from_slice(response.body.as_slice());
      break;
    }

    if response.status != 206u32 {
      if buf.is_empty() && response.body.len() as u64 <= budget.max_total_bytes {
        if let Ok(reply) = serde_json::from_slice::<Reply<serde_json::Value>>(&response.body) {
          if let Some(err) = reply.error {
            return Err(anyhow!(
              "rpc {} returned HTTP status {}: {}",
              endpoint,
              response.status,
              err.message
            ));
          }
        }
      }
      return Err(anyhow!(
        "rpc {} returned unexpected HTTP status {}",
        endpoint,
        response.status
      ));
    }

    let content_range = extract_content_range(&response.headers)?;

    if content_range.total > budget.max_total_bytes {
      return Err(anyhow!(
        "rpc {} Content-Range total {} exceeds limit {}",
        endpoint,
        content_range.total,
        budget.max_total_bytes
      ));
    }

    match expected_total {
      Some(prev_total) if prev_total != content_range.total => {
        return Err(anyhow!(
          "rpc {} Content-Range total changed from {} to {}",
          endpoint,
          prev_total,
          content_range.total
        ));
      }
      None => expected_total = Some(content_range.total),
      Some(_) => {}
    }

    if content_range.start != range.0 || content_range.end > range.1 {
      return Err(anyhow!(
        "rpc {} Content-Range {}-{} does not fit requested {}-{}",
        endpoint,
        content_range.start,
        content_range.end,
        range.0,
        range.1
      ));
    }

    if content_range.start != buf.len() as u64 {
      return Err(anyhow!(
        "rpc {} Content-Range start {} does not match received offset {}",
        endpoint,
        content_range.start,
        buf.len()
      ));
    }

    let expected_chunk_len = content_range.end - content_range.start + 1;
    if response.body.len() as u64 != expected_chunk_len {
      return Err(anyhow!(
        "rpc {} body length {} does not match Content-Range {}-{} ({} bytes)",
        endpoint,
        response.body.len(),
        content_range.start,
        content_range.end,
        expected_chunk_len
      ));
    }

    buf.extend_from_slice(response.body.as_slice());

    let Some(new_range) = next_range(content_range.end, content_range.total, MAX_RESPONSE_BYTES)
    else {
      break;
    };

    log!(DEBUG, "bytes range: {:?} => {:?}", range, new_range);
    range = new_range;
  }

  if let Some(total) = expected_total {
    if buf.len() as u64 != total {
      return Err(anyhow!(
        "rpc {} assembled {} bytes but Content-Range total was {}",
        endpoint,
        buf.len(),
        total
      ));
    }
  }

  log!(
    DEBUG,
    "reading all {} bytes from rpc {}, consumed {} cycles",
    buf.len(),
    endpoint,
    total_cycles
  );
  let reply: Reply<R> = serde_json::from_slice(&buf)?;
  if let Some(err) = reply.error {
    return Err(anyhow!("rpc error: {:?} => {}", endpoint, err.message));
  }
  reply
    .result
    .ok_or(anyhow!("rpc error: {:?} => {}", endpoint, "No result"))
}

async fn make_rpc<R>(
  url: impl ToString,
  endpoint: &'static str,
  params: impl Into<serde_json::Value> + Clone,
  budget: RpcBudget,
  subnet_nodes: u64,
) -> Result<R>
where
  R: for<'a> Deserialize<'a> + std::fmt::Debug,
{
  make_rpc_with_transport(
    url,
    endpoint,
    params,
    budget,
    subnet_nodes,
    ic_cdk::api::id(),
    |args, cycles| async move { http_request(args, cycles).await.map(|(resp,)| resp) },
  )
  .await
}

async fn inner_get_block(
  url: &str,
  max_response_bytes: u64,
  subnet_nodes: u64,
  hash: BlockHash,
) -> Result<Block> {
  let args = [into_json(hash)?, 0.into()];
  let budget = RpcBudget::new(
    max_response_bytes,
    MAX_BLOCK_RPC_RESPONSE_BYTES,
    MAX_BLOCK_RPC_REQUESTS,
    subnet_nodes,
  );
  let hex: String = make_rpc(url, "getblock", args.to_vec(), budget, subnet_nodes).await?;
  Ok(encode::deserialize_hex(&hex)?)
}

pub(crate) async fn get_block(hash: BlockHash) -> Result<crate::index::updater::BlockData> {
  let config = crate::index::mem_get_config();
  let block = inner_get_block(
    &config.bitcoin_rpc_url,
    MAX_RESPONSE_BYTES,
    config.get_subnet_nodes(),
    hash,
  )
  .await?;

  if block.block_hash() != hash {
    return Err(anyhow!("wrong block hash: {}", hash.to_string()));
  }

  block
    .check_merkle_root()
    .then(|| crate::index::updater::BlockData::from(block))
    .ok_or(anyhow!("wrong block merkle root: {}", hash.to_string()))
}

async fn inner_get_raw_transaction_info(
  url: &str,
  max_response_bytes: u64,
  subnet_nodes: u64,
  txid: &Txid,
  block_hash: Option<&BlockHash>,
) -> Result<GetRawTransactionResult> {
  let args = [
    into_json(txid)?,
    into_json(true)?,
    opt_into_json(block_hash)?,
  ];
  let budget = RpcBudget::new(
    max_response_bytes,
    MAX_RAW_TX_RPC_RESPONSE_BYTES,
    MAX_RAW_TX_RPC_REQUESTS,
    subnet_nodes,
  );
  let res: GetRawTransactionResult = make_rpc(
    url,
    "getrawtransaction",
    args.to_vec(),
    budget,
    subnet_nodes,
  )
  .await?;
  Ok(res)
}

// 1885 ~ 3522 bytes
pub(crate) async fn get_raw_transaction_info(
  txid: &Txid,
  block_hash: Option<&BlockHash>,
) -> Result<GetRawTransactionResult> {
  let config = crate::index::mem_get_config();
  inner_get_raw_transaction_info(
    &config.bitcoin_rpc_url,
    4_096,
    config.get_subnet_nodes(),
    txid,
    block_hash,
  )
  .await
}

async fn inner_get_block_header_info(
  url: &str,
  max_response_bytes: u64,
  subnet_nodes: u64,
  hash: &bitcoin::BlockHash,
) -> Result<GetBlockHeaderResult> {
  let args = [into_json(hash)?, true.into()];
  let budget = RpcBudget::new(
    max_response_bytes,
    MAX_HEADER_RPC_RESPONSE_BYTES,
    MAX_HEADER_RPC_REQUESTS,
    subnet_nodes,
  );
  let res: GetBlockHeaderResult =
    make_rpc(url, "getblockheader", args.to_vec(), budget, subnet_nodes).await?;
  Ok(res)
}

// 640 ~ 644 bytes
pub(crate) async fn get_block_header_info(
  hash: &bitcoin::BlockHash,
) -> Result<GetBlockHeaderResult> {
  let config = crate::index::mem_get_config();
  inner_get_block_header_info(
    &config.bitcoin_rpc_url,
    1_024,
    config.get_subnet_nodes(),
    hash,
  )
  .await
}

async fn inner_get_block_hash(
  url: &str,
  max_response_bytes: u64,
  subnet_nodes: u64,
  height: u32,
) -> Result<BlockHash> {
  let args: [serde_json::Value; 1] = [(height as u64).into()];
  let budget = RpcBudget::new(
    max_response_bytes,
    MAX_HASH_RPC_RESPONSE_BYTES,
    MAX_HASH_RPC_REQUESTS,
    subnet_nodes,
  );
  let res: BlockHash = make_rpc(url, "getblockhash", args.to_vec(), budget, subnet_nodes).await?;
  Ok(res)
}

pub(crate) async fn get_block_hash(height: u32) -> Result<BlockHash> {
  let config = crate::index::mem_get_config();
  inner_get_block_hash(
    &config.bitcoin_rpc_url,
    256,
    config.get_subnet_nodes(),
    height,
  )
  .await
}

/// Shorthand for converting a variable into a serde_json::Value.
fn into_json<T>(val: T) -> Result<serde_json::Value>
where
  T: serde::ser::Serialize,
{
  Ok(serde_json::to_value(val)?)
}

/// Shorthand for converting an Option into an Option<serde_json::Value>.
fn opt_into_json<T>(opt: Option<T>) -> Result<serde_json::Value>
where
  T: serde::ser::Serialize,
{
  match opt {
    Some(val) => Ok(into_json(val)?),
    None => Ok(serde_json::Value::Null),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::collections::VecDeque;
  use std::pin::pin;
  use std::sync::Arc;
  use std::task::{Context, Poll, Wake, Waker};

  fn poll_once<F: Future>(future: F) -> F::Output {
    struct Noop;
    impl Wake for Noop {
      fn wake(self: Arc<Self>) {}
    }
    let waker = Waker::from(Arc::new(Noop));
    match pin!(future).poll(&mut Context::from_waker(&waker)) {
      Poll::Ready(output) => output,
      Poll::Pending => panic!("transport future did not complete"),
    }
  }

  fn range_header(args: &CanisterHttpRequestArgument) -> String {
    args
      .headers
      .iter()
      .find(|h| h.name.eq_ignore_ascii_case("Range"))
      .unwrap()
      .value
      .clone()
  }

  fn http_response(status: u32, content_range: Option<&str>, body: Vec<u8>) -> HttpResponse {
    let mut headers = Vec::new();
    if let Some(cr) = content_range {
      headers.push(HttpHeader {
        name: "Content-Range".to_string(),
        value: cr.to_string(),
      });
    }
    HttpResponse {
      status: candid::Nat::from(status),
      headers,
      body,
    }
  }

  fn json_rpc_string_body(target_len: usize) -> (Vec<u8>, String) {
    let prefix = r#"{"id":"btc0","error":null,"result":""#;
    let suffix = r#""}"#;
    assert!(target_len >= prefix.len() + suffix.len());
    let payload_len = target_len - prefix.len() - suffix.len();
    let payload = "a".repeat(payload_len);
    let body = format!("{prefix}{payload}{suffix}").into_bytes();
    assert_eq!(body.len(), target_len);
    (body, payload)
  }

  #[test]
  fn next_range_handles_one_byte_final_chunk_and_completion() {
    assert_eq!(
      next_range(4_095, 4_097, MAX_RESPONSE_BYTES),
      Some((4_096, 4_096))
    );
    assert_eq!(next_range(4_096, 4_097, MAX_RESPONSE_BYTES), None);
    assert_eq!(next_range(0, 1, MAX_RESPONSE_BYTES), None);
    assert_eq!(next_range(0, 2, MAX_RESPONSE_BYTES), Some((1, 1)));
  }

  #[test]
  fn parse_content_range_rejects_malformed_values_without_panicking() {
    for bad in [
      "",
      "bytes",
      "bytes 0-1",
      "bytes 0/2",
      "bytes */4097",
      "bytes 0-4095/*",
      "bytes 0-0/0",
      "bytes 5-4/10",
      "bytes 0-10/10",
      "bytes +0-1/2",
      "items 0-1/2",
      "bytes 0-1/2/3",
    ] {
      assert!(
        parse_content_range(bad).is_err(),
        "expected error for {bad:?}"
      );
    }
    assert_eq!(
      parse_content_range("bytes 4096-4096/4097").unwrap(),
      ContentRange {
        start: 4096,
        end: 4096,
        total: 4097,
      }
    );
  }

  #[test]
  fn assembles_4097_byte_response_with_one_byte_final_range() {
    let (full_body, expected_payload) = json_rpc_string_body(4_097);
    let mut responses = VecDeque::from([
      Ok(http_response(
        206,
        Some("bytes 0-4095/4097"),
        full_body[0..4_096].to_vec(),
      )),
      Ok(http_response(
        206,
        Some("bytes 4096-4096/4097"),
        full_body[4_096..4_097].to_vec(),
      )),
    ]);
    let mut seen_ranges = Vec::new();
    let budget = RpcBudget::new(
      4_096,
      MAX_RAW_TX_RPC_RESPONSE_BYTES,
      MAX_RAW_TX_RPC_REQUESTS,
      13,
    );

    let result: String = poll_once(make_rpc_with_transport(
      "https://rpc.example",
      "getrawtransaction",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |args, _cycles| {
        seen_ranges.push(range_header(&args));
        let next = responses.pop_front().expect("unexpected extra request");
        async move { next }
      },
    ))
    .unwrap();

    assert_eq!(result, expected_payload);
    assert_eq!(seen_ranges, vec!["bytes=0-4095", "bytes=4096-4096"]);
  }

  #[test]
  fn rejects_repeated_nonprogressing_content_range_after_first_mismatch() {
    let mut calls = 0usize;
    let budget = RpcBudget::new(
      4_096,
      MAX_RAW_TX_RPC_RESPONSE_BYTES,
      MAX_RAW_TX_RPC_REQUESTS,
      13,
    );

    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        calls += 1;
        async { Ok(http_response(206, Some("bytes 0-0/100"), vec![b'{'])) }
      },
    ))
    .unwrap_err();

    assert_eq!(calls, 2, "must fail immediately on the first stale range");
    assert!(
      err.to_string().contains("does not fit requested"),
      "unexpected error: {err}"
    );
  }

  #[test]
  fn rejects_overlapping_regressing_or_oversized_content_range() {
    let budget = RpcBudget::new(100, 1_000, 10, 13);

    // Advertised total exceeds allowed limit.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async { Ok(http_response(206, Some("bytes 0-9/1001"), vec![b'x'; 10])) },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("exceeds limit"), "{err}");

    // Body length disagrees with Content-Range.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async { Ok(http_response(206, Some("bytes 0-9/20"), vec![b'x'; 5])) },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("body length"), "{err}");

    // Total changes between chunks.
    let mut responses = VecDeque::from([
      Ok(http_response(206, Some("bytes 0-9/20"), vec![b'x'; 10])),
      Ok(http_response(206, Some("bytes 10-19/25"), vec![b'x'; 10])),
    ]);
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        let next = responses.pop_front().unwrap();
        async move { next }
      },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("total changed"), "{err}");
  }

  #[test]
  fn rejects_non_206_status_and_200_after_206() {
    let budget = RpcBudget::new(100, 1_000, 10, 13);

    // Non-200/206 status with Content-Range header (e.g. 416 or 500) must be rejected.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async { Ok(http_response(416, Some("bytes 0-9/20"), vec![b'x'; 10])) },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("unexpected HTTP status"), "{err}");

    // HTTP 500 with a JSON-RPC error body preserves the error message and fails immediately.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getrawtransaction",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async {
        Ok(http_response(
          500,
          None,
          br#"{"id":"btc0","result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction"}}"#.to_vec(),
        ))
      },
    ))
    .unwrap_err();
    assert!(
      err
        .to_string()
        .contains("No such mempool or blockchain transaction"),
      "{err}"
    );

    // HTTP 200 following a 206 partial chunk must be rejected.
    let mut responses = VecDeque::from([
      Ok(http_response(206, Some("bytes 0-9/20"), vec![b'x'; 10])),
      Ok(http_response(
        200,
        None,
        b"{\"id\":\"btc0\",\"result\":\"ok\"}".to_vec(),
      )),
    ]);
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        let next = responses.pop_front().unwrap();
        async move { next }
      },
    ))
    .unwrap_err();
    assert!(
      err.to_string().contains("HTTP 200 after partial 206"),
      "{err}"
    );
  }

  #[test]
  fn stops_valid_progressing_chunks_at_request_and_cycle_budgets() {
    // Request budget: server drips 1 byte per valid 206 response.
    let mut calls = 0u64;
    let req_budget = RpcBudget {
      initial_range_bytes: 100,
      max_total_bytes: 1_000,
      max_requests: 3,
      max_cycles: u128::MAX,
    };
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      req_budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        let idx = calls;
        calls += 1;
        let header = format!("bytes {idx}-{idx}/100");
        async move { Ok(http_response(206, Some(&header), vec![b'a'])) }
      },
    ))
    .unwrap_err();
    assert_eq!(calls, 3);
    assert!(err.to_string().contains("max range requests"), "{err}");

    // Cycle budget: stop before sending a request that would exceed max_cycles.
    let mut cycle_calls = 0u64;
    let one_call_cycles = estimate_cycles(600, 100 + RESPONSE_OVERHEAD_BYTES, 13);
    let cycle_budget = RpcBudget {
      initial_range_bytes: 100,
      max_total_bytes: 1_000,
      max_requests: 10,
      max_cycles: one_call_cycles + 1,
    };
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      cycle_budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        let idx = cycle_calls;
        cycle_calls += 1;
        let header = format!("bytes {idx}-{idx}/100");
        async move { Ok(http_response(206, Some(&header), vec![b'a'])) }
      },
    ))
    .unwrap_err();
    assert_eq!(cycle_calls, 1);
    assert!(err.to_string().contains("cycle budget exceeded"), "{err}");
  }

  #[test]
  fn accepts_single_http_200_response_within_limit() {
    let (body, expected) = json_rpc_string_body(64);
    let budget = RpcBudget::new(256, MAX_HASH_RPC_RESPONSE_BYTES, MAX_HASH_RPC_REQUESTS, 13);
    let res: String = poll_once(make_rpc_with_transport(
      "https://rpc.example",
      "getblockhash",
      serde_json::json!([1]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        let body = body.clone();
        async move { Ok(http_response(200, None, body)) }
      },
    ))
    .unwrap();
    assert_eq!(res, expected);
  }

  #[test]
  fn rejects_duplicate_content_range_headers_overshoot_and_oversized_200() {
    let budget = RpcBudget::new(100, 1_000, 10, 13);

    // Duplicate Content-Range headers on 206.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async {
        Ok(HttpResponse {
          status: candid::Nat::from(206u32),
          headers: vec![
            HttpHeader {
              name: "Content-Range".to_string(),
              value: "bytes 0-9/20".to_string(),
            },
            HttpHeader {
              name: "content-range".to_string(),
              value: "bytes 0-9/20".to_string(),
            },
          ],
          body: vec![b'x'; 10],
        })
      },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("multiple Content-Range"), "{err}");

    // Content-Range end exceeds requested range end (0-99).
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async { Ok(http_response(206, Some("bytes 0-100/200"), vec![b'x'; 101])) },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("does not fit requested"), "{err}");

    // HTTP 200 body exceeds max_total_bytes.
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| async { Ok(http_response(200, None, vec![b'x'; 1_001])) },
    ))
    .unwrap_err();
    assert!(err.to_string().contains("exceeds limit"), "{err}");
  }

  #[test]
  fn enforces_cycle_budget_across_retries() {
    let mut attempts = 0usize;
    let one_call_cycles = estimate_cycles(600, 100 + RESPONSE_OVERHEAD_BYTES, 13);
    // Enough for attempt 1 + retry 1 (1.0x + 1.1x), not enough for retry 2 (+1.21x).
    let budget = RpcBudget {
      initial_range_bytes: 100,
      max_total_bytes: 1_000,
      max_requests: 10,
      max_cycles: one_call_cycles * 2 + one_call_cycles / 2,
    };
    let err = poll_once(make_rpc_with_transport::<String, _, _>(
      "https://rpc.example",
      "getblock",
      serde_json::json!([]),
      budget,
      13,
      Principal::anonymous(),
      |_args, _cycles| {
        attempts += 1;
        async { Err((RejectionCode::SysTransient, "transient error".to_string())) }
      },
    ))
    .unwrap_err();
    assert_eq!(attempts, 2);
    assert!(err.to_string().contains("cycle budget exceeded"), "{err}");
  }
}
