#include "service.h"
#include "server.h"

namespace janus {

class TxLogServer;
class RaftServer;

void ShardKvServiceImpl::Put(const uint64_t& opid,
                             const string& k,
                             const string& v,
                             uint32_t* ret,
                             rrr::DeferredReply* defer) {
  *ret = sp_svr_->Put(opid, k, v);
  defer->reply();
}

void ShardKvServiceImpl::Append(const uint64_t& opid, 
                                const string& k,
                                const string& v,
                                uint32_t* ret,
                                rrr::DeferredReply* defer) {
  *ret = sp_svr_->Append(opid, k, v);
  defer->reply();
}

void ShardKvServiceImpl::Get(const uint64_t& opid, 
                             const string& k,
                             uint32_t* ret,
                             string* v,
                             rrr::DeferredReply* defer) {
  *ret = sp_svr_->Get(opid, k, v);
  defer->reply();
}

void ShardKvServiceImpl::Prepare(const uint64_t& tx_id,
                                 const vector<string>& keys,
                                 const vector<string>& read_keys,
                                 const vector<string>& vals,
                                 uint32_t* ret,
                                 rrr::DeferredReply* defer) {
  *ret = sp_svr_->Prepare(tx_id, keys, read_keys, vals);
  defer->reply();
}

void ShardKvServiceImpl::Abort(const uint64_t& tx_id,
                               const vector<string>& keys,
                               uint32_t* ret,
                               rrr::DeferredReply* defer) {
  *ret = sp_svr_->Abort(tx_id, keys);
  defer->reply();
}

void ShardKvServiceImpl::Commit(const uint64_t& tx_id,
                                const vector<uint64_t>& op_ids,
                                const vector<string>& keys,
                                const vector<string>& vals,
                                uint32_t* ret,
                                rrr::DeferredReply* defer) {
  *ret = sp_svr_->Commit(tx_id, op_ids, keys, vals);
  defer->reply();
}

void ShardKvServiceImpl::UnsafeGet(const string& k,
                                   uint32_t* ret,
                                   string* v,
                                   rrr::DeferredReply* defer) {
  *ret = sp_svr_->UnsafeGet(k, v);
  defer->reply();
}

} // namespace janus