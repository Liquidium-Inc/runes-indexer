use anyhow::anyhow;
use bitcoin::{block::Header, BlockHash};
use candid::{self, CandidType, Deserialize, Principal};
use ic_cdk::api::{call::RejectionCode, management_canister::bitcoin::BitcoinNetwork};

pub type Height = u32;
pub type BlockHeader = Vec<u8>;

/// A request for getting the block headers for a given height range.
#[derive(CandidType, Debug, Deserialize, PartialEq, Eq)]
pub struct GetBlockHeadersRequest {
  pub start_height: Height,
  pub end_height: Option<Height>,
  pub network: BitcoinNetwork,
}

/// The response returned for a request for getting the block headers from a given height.
#[derive(CandidType, Debug, Deserialize, PartialEq, Eq, Clone)]
pub struct GetBlockHeadersResponse {
  pub tip_height: Height,
  pub block_headers: Vec<BlockHeader>,
}

/// Returns the block headers in the given height range.
pub(crate) async fn get_block_headers(
  network: BitcoinNetwork,
  start_height: u32,
  end_height: Option<u32>,
) -> Result<(GetBlockHeadersResponse,), (RejectionCode, String)> {
  let cycles = match network {
    BitcoinNetwork::Mainnet => 10_000_000_000,
    BitcoinNetwork::Testnet => 10_000_000_000,
    BitcoinNetwork::Regtest => 0,
  };

  let request = GetBlockHeadersRequest {
    start_height,
    end_height,
    network,
  };

  let res = ic_cdk::api::call::call_with_payment128::<
    (GetBlockHeadersRequest,),
    (GetBlockHeadersResponse,),
  >(
    Principal::management_canister(),
    "bitcoin_get_block_headers",
    (request,),
    cycles,
  )
  .await;

  res
}

pub async fn get_block_header(
  network: BitcoinNetwork,
  height: u32,
) -> crate::Result<Option<Header>> {
  // We're using direct HTTPS outcalls to Bitcoin node to fetch block headers for regtest
  if network == BitcoinNetwork::Regtest {
    let Ok(hash) = crate::rpc::get_block_hash(height).await else {
      return Ok(None);
    };
    let header = crate::rpc::get_block_header_raw(&hash).await?;
    if header.block_hash() != hash {
      return Err(anyhow!(
        "wrong regtest block header hash at height {}: expected {}, got {}",
        height,
        hash,
        header.block_hash()
      ));
    }
    return Ok(Some(header));
  }

  match get_block_headers(network, height, Some(height)).await {
    Ok(response) => {
      if response.0.block_headers.len() != 1 {
        return Err(anyhow!(
          "expected 1 header at height {}, got {}",
          height,
          response.0.block_headers.len()
        ));
      }
      let header_bytes = &response.0.block_headers[0];
      let header = bitcoin::consensus::deserialize::<Header>(header_bytes)
        .map_err(|_| anyhow!("failed to decode block header at height: {}", height))?;

      Ok(Some(header))
    }
    Err(err)
      if err.0 == RejectionCode::CanisterReject && err.1.contains("StartHeightDoesNotExist") =>
    {
      Ok(None)
    }
    Err(err) => Err(anyhow!("failed to bitcoin_get_block_headers: {:?}", err)),
  }
}

pub async fn get_block_hash(
  network: BitcoinNetwork,
  height: u32,
) -> crate::Result<Option<BlockHash>> {
  // We're using direct HTTPS outcalls to Bitcoin node to fetch block hashes for regtest
  if network == BitcoinNetwork::Regtest {
    return match crate::rpc::get_block_hash(height).await {
      Ok(hash) => Ok(Some(hash)),
      Err(_err) => Ok(None),
    };
  }

  Ok(
    get_block_header(network, height)
      .await?
      .map(|header| header.block_hash()),
  )
}
