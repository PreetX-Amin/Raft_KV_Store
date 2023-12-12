
#pragma once

#include "../deptran/__dep__.h"
#include "../deptran/marshallable.h"
#include "../deptran/communicator.h"
#include "../deptran/raft/server.h"
#include "../kv/server.h"
#include "../shardmaster/service.h"

namespace janus {
class RaftServer;

const int TX_COMMITTED = 101;
const int TX_ABORTED = 102;
const int TX_NOTFOUND = 103;

class ShardKvClient;
class ShardKvServer {
 public:

  shared_ptr<TxLogServer> sp_log_svr_; 
  int64_t op_id_cnt_ = 0;
  uint32_t cli_cnt_ = 0;
  map<string, shared_ptr<IntEvent>> outstanding_requests_{};
  map<string, string> kv_store_;
  map<string, bool_t> kv_store_locks_;
  std::mutex kv_store_locks_mu_;
  ShardConfig shard_config_;

  RaftServer& GetRaftServer() {
    auto p = dynamic_pointer_cast<RaftServer>(sp_log_svr_);
    verify(p != nullptr);
    return *p;
  }

  int64_t GetNextOpId();

  int Put(const uint64_t& op_id,
          const string& k,
          const string& v);

  int Append(const uint64_t& op_id, 
             const string& k,
             const string& v);

  int Get(const uint64_t& op_id, 
          const string& k,
          string* v);

  int Prepare(const uint64_t& tx_id,
              const vector<string>& keys,
              const vector<string>& read_keys,
              const vector<string>& vals);

  int Abort(const uint64_t& tx_id,
            const vector<string>& keys);

  int Commit(const uint64_t& tx_id,
             const vector<uint64_t>& op_ids,
             const vector<string>& keys,
             const vector<string>& vals);

  int UnsafeGet(const string& k, string* v);

  void OnNextCommand(Marshallable& m);

  void Setup();
  static shared_ptr<ShardKvClient> CreateClient(Communicator* comm);
};

}; // namespace janus