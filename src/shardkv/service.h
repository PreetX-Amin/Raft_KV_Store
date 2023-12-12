
#pragma once

#include "../deptran/__dep__.h"
// #include "../deptran/constants.h"
// #include "../deptran/command.h"
// #include "../deptran/procedure.h"
// #include "../deptran/command_marshaler.h"
#include "shardkv_rpc.h"

namespace janus {

class TxLogServer;
class ShardKvServer;
class ShardKvServiceImpl : public ShardKvService {
 public:
  shared_ptr<ShardKvServer> sp_svr_{nullptr};
  ShardKvServiceImpl() {}
   
  void Put(const uint64_t& op_id, 
           const string& k,
           const string& v,
           uint32_t* ret,
           rrr::DeferredReply* defer) override;

  void Append(const uint64_t& op_id, 
              const string& k,
              const string& v,
              uint32_t* ret,
              rrr::DeferredReply* defer) override;

  void Get(const uint64_t& op_id, 
           const string& k,
           uint32_t* ret,
           string* v,
           rrr::DeferredReply* defer) override;

  void Prepare(const uint64_t& tx_id,
               const vector<string>& keys,
               const vector<string>& read_keys,
               const vector<string>& vals,
               uint32_t* ret,
               rrr::DeferredReply* defer) override;

  void Abort(const uint64_t& tx_id,
             const vector<string>& keys,
             uint32_t* ret,
             rrr::DeferredReply* defer) override;

  void Commit(const uint64_t& tx_id,
              const vector<uint64_t>& op_ids,
              const vector<string>& keys,
              const vector<string>& vals,
              uint32_t* ret,
              rrr::DeferredReply* defer) override;

  void UnsafeGet(const string& k,
                 uint32_t* ret,
                 string* v,
                 rrr::DeferredReply* defer) override;
};

} // namespace janus
