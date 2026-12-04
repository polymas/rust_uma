//! 从 pending 交易的 calldata 解析 OOv2 的 propose / dispute 调用，并合成一条与链上
//! ProposePrice / DisputePrice 日志等价的 `RpcLog`，交给现有 `Processor::process`。
//!
//! 支持的调用（都发往 OOv2 本体，不认识的包装合约一律跳过）：
//! - `proposePrice(address,bytes32,uint256,bytes,int256)`
//! - `proposePriceFor(address proposer,address,bytes32,uint256,bytes,int256)`
//! - `disputePrice(address,bytes32,uint256,bytes)`
//! - `disputePriceFor(address disputer,address,bytes32,uint256,bytes)`
//! - `multicall(bytes[])`，其中每一项是上面四种之一
//!
//! 另外认一种包装合约：Polymarket V3（requester 是 UMA 的 OOReporter）的提案人全部经代理
//! `0x632da7ec…dd13` 提交，calldata 里没有 OO 的选择器（2026-12-04 实测，65 笔交易 229 个提案
//! 与链上日志逐条一致）：
//! - `0xb762b23c`：一个提案。参数第 0 个字是请求元组的偏移，第 1 个字是提案人。
//! - `0xd48c1d88`：一批提案。参数第 0 个字是数组偏移，每项是（请求元组的偏移，保证金）。
//! - `0x437b9116(bytes[])`：每一项是上面两种之一。
//!
//! 请求元组是（预言机地址，requester，identifier，时间戳，ancillary 偏移，报价，……）。预言机
//! 地址写在 calldata 里，所以合成日志的 `address` 用它，不用交易的目标合约。
//!
//! 合成日志的字段取值：`transactionHash` = pending 交易哈希；`logIndex` = 该调用在交易
//! 里的序号；`blockNumber` = 0（尚未进块）；`address` = 交易的目标合约（代理调用是元组里的
//! 预言机地址）。事件 data 的布局
//! 与链上一致（见 `uma/events/propose_price.rs`），所以解码、富化、编码全部原样复用。

use sha3::{Digest, Keccak256};

use crate::uma::events::{RpcLog, TOPIC_DISPUTE_PRICE, TOPIC_PROPOSE_PRICE};

const SEL_PROPOSE: [u8; 4] = [0xb8, 0xb4, 0xf9, 0x08];
const SEL_PROPOSE_FOR: [u8; 4] = [0x7c, 0x82, 0x28, 0x8f];
const SEL_DISPUTE: [u8; 4] = [0xfb, 0xa7, 0xf1, 0xe3];
const SEL_DISPUTE_FOR: [u8; 4] = [0x76, 0xc7, 0x82, 0x3f];
const SEL_MULTICALL: [u8; 4] = [0xac, 0x96, 0x50, 0xd8];
const SEL_PROXY_ONE: [u8; 4] = [0xb7, 0x62, 0xb2, 0x3c];
const SEL_PROXY_BATCH: [u8; 4] = [0xd4, 0x8c, 0x1d, 0x88];
const SEL_PROXY_MULTI: [u8; 4] = [0x43, 0x7b, 0x91, 0x16];
/// 一笔交易里最多解析这么多个调用，防止恶意 calldata 让解析跑很久。
const MAX_CALLS: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallKind {
    Propose,
    Dispute,
}

/// 一次 propose / dispute 调用里能从 calldata 拿到的全部字段。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OracleCall {
    pub kind: CallKind,
    pub requester: [u8; 20],
    pub identifier: [u8; 32],
    pub timestamp: [u8; 32],
    pub ancillary: Vec<u8>,
    /// propose 的报价；dispute 的 calldata 里没有报价，为 0。
    pub price: [u8; 32],
    /// `proposePriceFor` / `disputePriceFor` 里显式指定的提案人 / 争议人。
    pub actor: Option<[u8; 20]>,
    /// 代理调用里写明的预言机地址。直接发给 OO 的调用是 `None`（预言机就是交易的目标合约）。
    pub oracle: Option<[u8; 20]>,
}

impl OracleCall {
    /// 与 UMA 自己的请求编号等价的去重键：同一 requester、问题（ancillary 的 keccak）和
    /// 请求时间戳。对 Polymarket 适配合约来说即 (condition_id, 请求时间戳)。
    pub fn request_key(&self) -> RequestKey {
        RequestKey {
            requester: self.requester,
            question_id: Keccak256::digest(&self.ancillary).into(),
            timestamp: u64_word(&self.timestamp),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Ord, PartialOrd)]
pub struct RequestKey {
    pub requester: [u8; 20],
    pub question_id: [u8; 32],
    pub timestamp: u64,
}

impl RequestKey {
    /// 同一个市场（同 requester + 同问题）的不同轮请求共用这个键。
    pub fn market(&self) -> ([u8; 20], [u8; 32]) {
        (self.requester, self.question_id)
    }
}

fn u64_word(w: &[u8; 32]) -> u64 {
    u64::from_be_bytes(w[24..].try_into().expect("8 bytes"))
}

fn word(b: &[u8], i: usize) -> Option<[u8; 32]> {
    b.get(i * 32..(i + 1) * 32)
        .map(|s| s.try_into().expect("32 bytes"))
}

fn usize_at(b: &[u8], offset: usize) -> Option<usize> {
    let w: [u8; 32] = b.get(offset..offset + 32)?.try_into().ok()?;
    if w[..24].iter().any(|x| *x != 0) {
        return None;
    }
    usize::try_from(u64::from_be_bytes(w[24..].try_into().ok()?)).ok()
}

fn dynamic_bytes(args: &[u8], head_index: usize) -> Option<Vec<u8>> {
    let off = usize_at(args, head_index * 32)?;
    let len = usize_at(args, off)?;
    args.get(off + 32..off + 32 + len).map(<[u8]>::to_vec)
}

fn address(w: [u8; 32]) -> [u8; 20] {
    w[12..].try_into().expect("20 bytes")
}

fn decode_one(call: &[u8]) -> Option<OracleCall> {
    let (sel, args) = (call.get(..4)?, call.get(4..)?);
    let (kind, o) = match sel {
        s if s == SEL_PROPOSE => (CallKind::Propose, 0),
        s if s == SEL_PROPOSE_FOR => (CallKind::Propose, 1),
        s if s == SEL_DISPUTE => (CallKind::Dispute, 0),
        s if s == SEL_DISPUTE_FOR => (CallKind::Dispute, 1),
        _ => return None,
    };
    Some(OracleCall {
        kind,
        actor: if o == 1 {
            Some(address(word(args, 0)?))
        } else {
            None
        },
        requester: address(word(args, o)?),
        identifier: word(args, o + 1)?,
        timestamp: word(args, o + 2)?,
        ancillary: dynamic_bytes(args, o + 3)?,
        price: if kind == CallKind::Propose {
            word(args, o + 4)?
        } else {
            [0; 32]
        },
        oracle: None,
    })
}

/// 代理合约的请求元组，`t` 是它在 `args` 里的起点。
fn proxy_request(args: &[u8], t: usize, proposer: [u8; 20]) -> Option<OracleCall> {
    let at = |i: usize| -> Option<[u8; 32]> {
        let start = t.checked_add(i.checked_mul(32)?)?;
        args.get(start..start.checked_add(32)?)?.try_into().ok()
    };
    let anc_at = t.checked_add(usize_at(args, t.checked_add(4 * 32)?)?)?;
    let len = usize_at(args, anc_at)?;
    let anc_start = anc_at.checked_add(32)?;
    Some(OracleCall {
        kind: CallKind::Propose,
        oracle: Some(address(at(0)?)),
        requester: address(at(1)?),
        identifier: at(2)?,
        timestamp: at(3)?,
        ancillary: args.get(anc_start..anc_start.checked_add(len)?)?.to_vec(),
        price: at(5)?,
        actor: Some(proposer),
    })
}

/// 代理合约的一次调用（`0xb762b23c` 或 `0xd48c1d88`）。任何一项解析不了就整笔放弃：
/// 半批提案推出去比不推更糟。
fn decode_proxy(call: &[u8], out: &mut Vec<OracleCall>) -> Option<()> {
    let (sel, args) = (call.get(..4)?, call.get(4..)?);
    let proposer = address(word(args, 1)?);
    let head = usize_at(args, 0)?;
    if sel == SEL_PROXY_ONE {
        out.push(proxy_request(args, head, proposer)?);
        return Some(());
    }
    if sel != SEL_PROXY_BATCH {
        return None;
    }
    let n = usize_at(args, head)?;
    let base = head.checked_add(32)?;
    if n > MAX_CALLS {
        return None;
    }
    for i in 0..n {
        let item = base.checked_add(usize_at(args, base.checked_add(32 * i)?)?)?;
        let t = item.checked_add(usize_at(args, item)?)?;
        out.push(proxy_request(args, t, proposer)?);
    }
    Some(())
}

fn decode_proxy_input(input: &[u8]) -> Option<Vec<OracleCall>> {
    let mut out = Vec::new();
    if input.get(..4)? != SEL_PROXY_MULTI {
        decode_proxy(input, &mut out)?;
        return Some(out);
    }
    let args = input.get(4..)?;
    let off = usize_at(args, 0)?;
    let n = usize_at(args, off)?;
    let base = off.checked_add(32)?;
    if n > MAX_CALLS {
        return None;
    }
    for i in 0..n {
        let item = base.checked_add(usize_at(args, base.checked_add(32 * i)?)?)?;
        let len = usize_at(args, item)?;
        let start = item.checked_add(32)?;
        decode_proxy(args.get(start..start.checked_add(len)?)?, &mut out)?;
        if out.len() > MAX_CALLS {
            return None;
        }
    }
    Some(out)
}

/// 解析一笔交易 input；不认识的调用（包装合约、settle、requestPrice……）返回空。
pub fn decode_input(input: &[u8]) -> Vec<OracleCall> {
    if matches!(input.get(..4), Some(s) if s == SEL_PROXY_MULTI || s == SEL_PROXY_ONE || s == SEL_PROXY_BATCH)
    {
        return decode_proxy_input(input).unwrap_or_default();
    }
    if input.get(..4) == Some(&SEL_MULTICALL) {
        let args = &input[4..];
        let Some(off) = usize_at(args, 0) else {
            return Vec::new();
        };
        let Some(n) = usize_at(args, off) else {
            return Vec::new();
        };
        let base = off + 32;
        let mut out = Vec::new();
        for i in 0..n.min(MAX_CALLS) {
            let Some(eo) = usize_at(args, base + 32 * i) else {
                break;
            };
            let Some(len) = usize_at(args, base + eo) else {
                break;
            };
            if let Some(call) = args
                .get(base + eo + 32..base + eo + 32 + len)
                .and_then(decode_one)
            {
                out.push(call);
            }
        }
        return out;
    }
    decode_one(input).into_iter().collect()
}

fn pad32(len: usize) -> usize {
    len.div_ceil(32) * 32
}

fn hex0x(b: &[u8]) -> String {
    format!("0x{}", hex::encode(b))
}

fn topic_addr(a: &[u8; 20]) -> String {
    let mut w = [0u8; 32];
    w[12..].copy_from_slice(a);
    hex0x(&w)
}

/// 合成与链上事件等价的日志。`from` 是交易发送方（没有显式 actor 时作为提案人 / 争议人）。
pub fn synth_log(
    call: &OracleCall,
    tx_hash: &str,
    log_index: usize,
    to: &str,
    from: &[u8; 20],
) -> RpcLog {
    let actor = call.actor.unwrap_or(*from);
    // ProposePrice data: identifier, timestamp, ancillary 偏移, proposedPrice, expiration, currency, ancillary
    // DisputePrice  data: identifier, timestamp, ancillary 偏移, proposedPrice, ancillary
    let head_words = if call.kind == CallKind::Propose { 6 } else { 4 };
    let mut data = Vec::with_capacity(head_words * 32 + 32 + pad32(call.ancillary.len()));
    data.extend_from_slice(&call.identifier);
    data.extend_from_slice(&call.timestamp);
    let mut off = [0u8; 32];
    off[24..].copy_from_slice(&((head_words * 32) as u64).to_be_bytes());
    data.extend_from_slice(&off);
    data.extend_from_slice(&call.price);
    if call.kind == CallKind::Propose {
        // expirationTimestamp、currency：pending 时未知（到期时刻 = 上链区块时间 + liveness）。
        // 所以 mempool 推出去的提案 wire 上 `expires_at_unix` 是 0，即“未提供”。
        data.extend_from_slice(&[0u8; 64]);
    }
    let mut len = [0u8; 32];
    len[24..].copy_from_slice(&(call.ancillary.len() as u64).to_be_bytes());
    data.extend_from_slice(&len);
    data.extend_from_slice(&call.ancillary);
    data.resize(
        data.len() + pad32(call.ancillary.len()) - call.ancillary.len(),
        0,
    );

    let mut topics = vec![
        if call.kind == CallKind::Propose {
            TOPIC_PROPOSE_PRICE
        } else {
            TOPIC_DISPUTE_PRICE
        }
        .to_owned(),
        topic_addr(&call.requester),
    ];
    if call.kind == CallKind::Propose {
        topics.push(topic_addr(&actor));
    } else {
        // DisputePrice(requester, proposer, disputer)：proposer 在 calldata 里拿不到，填 0。
        topics.push(topic_addr(&[0; 20]));
        topics.push(topic_addr(&actor));
    }
    RpcLog {
        address: call
            .oracle
            .map_or_else(|| to.to_owned(), |oracle| hex0x(&oracle)),
        topics,
        data: hex0x(&data),
        block_number: "0x0".to_owned(),
        block_hash: String::new(),
        transaction_hash: tx_hash.to_owned(),
        transaction_index: None,
        log_index: format!("0x{log_index:x}"),
        removed: false,
    }
}

#[cfg(test)]
mod tests {
    //! 用真实主网交易做回归（WORKFLOW 第 2 节的硬规定）：同一笔交易，从 calldata 合成的日志
    //! 与回执里真实日志解码出来的字段必须完全一致。
    use super::*;
    use crate::uma::events::decode_signal_log;
    use serde_json::Value;

    fn fixture(name: &str) -> Value {
        let raw = match name {
            "propose_direct" => include_str!("../testdata/mempool/propose_direct.json"),
            "propose_multicall" => include_str!("../testdata/mempool/propose_multicall.json"),
            "dispute_direct" => include_str!("../testdata/mempool/dispute_direct.json"),
            "propose_v3_proxy_multi" => {
                include_str!("../testdata/mempool/propose_v3_proxy_multi.json")
            }
            "propose_v3_proxy_batch" => {
                include_str!("../testdata/mempool/propose_v3_proxy_batch.json")
            }
            _ => unreachable!(),
        };
        serde_json::from_str(raw).unwrap()
    }

    fn check(name: &str, expect_calls: usize) {
        let fx = fixture(name);
        let input = hex::decode(fx["input"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let from: [u8; 20] = hex::decode(fx["from"].as_str().unwrap().trim_start_matches("0x"))
            .unwrap()
            .try_into()
            .unwrap();
        let calls = decode_input(&input);
        assert_eq!(calls.len(), expect_calls, "{name}: 解析出的调用数");
        let real_logs: Vec<RpcLog> = serde_json::from_value(fx["logs"].clone()).unwrap();
        assert_eq!(real_logs.len(), expect_calls, "{name}: 回执里的事件数");
        for (i, (call, real)) in calls.iter().zip(&real_logs).enumerate() {
            let synth = synth_log(
                call,
                fx["hash"].as_str().unwrap(),
                i,
                fx["to"].as_str().unwrap(),
                &from,
            );
            let a = decode_signal_log(&synth, 1, &[], true).expect("合成日志可解码");
            let b = decode_signal_log(real, 1, &[], true).expect("真实日志可解码");
            assert_eq!(a.kind(), b.kind(), "{name}#{i} 事件类型");
            // 到期时刻只有上链后才知道：合成日志是 0，真实提案日志有值。其余字段必须相同。
            assert_eq!(
                a.request().expires_at_unix,
                0,
                "{name}#{i} 合成日志的到期时刻"
            );
            assert_eq!(
                b.request().expires_at_unix != 0,
                b.kind() == crate::model::EventKind::Propose,
                "{name}#{i} 真实日志的到期时刻"
            );
            let mut onchain = b.request().clone();
            onchain.expires_at_unix = 0;
            assert_eq!(
                a.request(),
                &onchain,
                "{name}#{i} 请求字段（requester/condition_id/ancillary/报价）"
            );
            assert_eq!(a.market_id(), b.market_id(), "{name}#{i} market_id");
            assert_eq!(
                a.chain().transaction_hash,
                b.chain().transaction_hash,
                "{name}#{i} 交易哈希"
            );
        }
    }

    /// 0x51f9e6c4…：0xa0b6210f 直接调 proposePrice，报 NO，区块 94694363。
    #[test]
    fn direct_propose_matches_onchain_log() {
        check("propose_direct", 1);
    }

    /// 0x51899e19…：multicall 里批量提交 2 个 proposePrice。
    #[test]
    fn multicall_proposes_match_onchain_logs() {
        check("propose_multicall", 2);
    }

    /// 0xc073c2ef…：0x3ca4d8f5 直接调 disputePrice，争议 0xa0b6210f 的 NO 提案，区块 94695288。
    /// dispute 的报价在 calldata 里拿不到（合成为 0），所以只比较请求键和 market_id。
    #[test]
    fn direct_dispute_matches_onchain_log_request() {
        let fx = fixture("dispute_direct");
        let input = hex::decode(fx["input"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let from: [u8; 20] = hex::decode(fx["from"].as_str().unwrap().trim_start_matches("0x"))
            .unwrap()
            .try_into()
            .unwrap();
        let calls = decode_input(&input);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].kind, CallKind::Dispute);
        let real: Vec<RpcLog> = serde_json::from_value(fx["logs"].clone()).unwrap();
        let synth = synth_log(
            &calls[0],
            fx["hash"].as_str().unwrap(),
            0,
            fx["to"].as_str().unwrap(),
            &from,
        );
        let a = decode_signal_log(&synth, 1, &[], true).unwrap();
        let b = decode_signal_log(&real[0], 1, &[], true).unwrap();
        assert_eq!(a.kind(), b.kind());
        assert_eq!(a.request().condition_id, b.request().condition_id);
        assert_eq!(a.request().requester, b.request().requester);
        assert_eq!(a.market_id(), b.market_id());
    }

    /// V3 提案走代理合约：合成日志必须和回执里的真实日志解出同样的请求，`address` 是 OO 本体。
    fn check_v3_proxy(name: &str, expect_calls: usize) {
        use crate::uma::events::common::{Route, V3Shape};
        use crate::uma::events::tests::V3_REQUESTER;
        use crate::uma::events::{DecodeOptions, decode_signal_log_with};
        let fx = fixture(name);
        let input = hex::decode(fx["input"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let from: [u8; 20] = hex::decode(fx["from"].as_str().unwrap().trim_start_matches("0x"))
            .unwrap()
            .try_into()
            .unwrap();
        let calls = decode_input(&input);
        let real_logs: Vec<RpcLog> = serde_json::from_value(fx["logs"].clone()).unwrap();
        assert_eq!(calls.len(), expect_calls, "{name}: 解析出的调用数");
        assert_eq!(real_logs.len(), expect_calls, "{name}: 回执里的事件数");
        let requester: [u8; 20] = hex::decode(V3_REQUESTER.trim_start_matches("0x"))
            .unwrap()
            .try_into()
            .unwrap();
        let v3_requesters = [requester];
        let options = DecodeOptions {
            allowed_emitters: &[],
            require_market_id: true,
            v3_requesters: &v3_requesters,
        };
        for (i, (call, real)) in calls.iter().zip(&real_logs).enumerate() {
            let synth = synth_log(
                call,
                fx["hash"].as_str().unwrap(),
                i,
                fx["to"].as_str().unwrap(),
                &from,
            );
            assert_eq!(
                synth.address.to_ascii_lowercase(),
                real.address.to_ascii_lowercase(),
                "{name}#{i} 合成日志的 address 是预言机，不是代理合约"
            );
            assert_eq!(synth.topics[..3], real.topics[..3], "{name}#{i} topics");
            let a = decode_signal_log_with(&synth, 1, &options).expect("合成日志可解码");
            let b = decode_signal_log_with(real, 1, &options).expect("真实日志可解码");
            assert_eq!(a.route(), Route::V3(V3Shape::Binary), "{name}#{i} 路径");
            assert_ne!(a.market_id(), 0, "{name}#{i} market_id");
            assert_eq!(a.request().expires_at_unix, 0);
            let mut onchain = b.request().clone();
            assert_ne!(onchain.expires_at_unix, 0);
            onchain.expires_at_unix = 0;
            assert_eq!(a.request(), &onchain, "{name}#{i} 请求字段");
            assert_eq!(call.request_key().requester, requester);
        }
    }

    /// 0xa128c7a4…（区块 98441421）：`0x437b9116` 里 3 个 `0xb762b23c`。
    #[test]
    fn v3_proxy_multi_matches_onchain_logs() {
        check_v3_proxy("propose_v3_proxy_multi", 3);
    }

    /// 0x3ebd3490…（区块 98441033）：`0xd48c1d88` 一次提交 9 个提案。
    #[test]
    fn v3_proxy_batch_matches_onchain_logs() {
        check_v3_proxy("propose_v3_proxy_batch", 9);
    }

    /// 截断到提案中间的代理 calldata 整笔放弃，不推半批。
    #[test]
    fn truncated_proxy_call_yields_nothing() {
        let fx = fixture("propose_v3_proxy_batch");
        let input = hex::decode(fx["input"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        for cut in [4, 36, 300, input.len() / 2, input.len() * 3 / 4] {
            assert!(decode_input(&input[..cut]).is_empty(), "cut={cut}");
        }
    }

    #[test]
    fn unknown_selector_is_ignored() {
        assert!(decode_input(&[0xde, 0xad, 0xbe, 0xef, 0, 0]).is_empty());
        assert!(decode_input(&[]).is_empty());
    }
}
