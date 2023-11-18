
#pragma once

#include "../deptran/__dep__.h"
#include "../deptran/marshallable.h"
#include "../deptran/communicator.h"
#include "../deptran/raft/server.h"

namespace janus {
 
class RaftServer;

const int KV_SUCCESS = 0;
const int KV_TIMEOUT = 1;
const int KV_NOTLEADER = 2;

class MultiStringMarshallable : public Marshallable {
 public:
  MultiStringMarshallable() : Marshallable(MarshallDeputy::CMD_MULTI_STRING) {} 
  vector<string> data_{};
  Marshal& ToMarshal(Marshal& m) const override;
  Marshal& FromMarshal(Marshal& m) override;
};

class KvClient;
class KvServer {
 public:

  shared_ptr<TxLogServer> sp_log_svr_; 
  int64_t op_id_cnt_ = 0;
  uint32_t cli_cnt_ = 0;
  uint64_t maxraftstate_ = 0;

  KvServer(uint64_t maxraftstate) ;
  ~KvServer() ;
  /* add your variables here */
  map<string, string> kv_map_;
  map<uint64_t, shared_ptr<IntEvent>> op_id_event_map_;
  vector<uint64_t> op_id_vec_;
  // bool put_flag_;
  // bool append_flag_;
  // bool get_flag_;

  RaftServer& GetRaftServer() {
    auto p = dynamic_pointer_cast<RaftServer>(sp_log_svr_);
    verify(p != nullptr);
    return *p;
  }

  int64_t GetNextOpId();

  void SaveSnapShot();

  int Put(const uint64_t& op_id,
          const string& k,
          const string& v);

  int Append(const uint64_t& op_id, 
             const string& k,
             const string& v);

  int Get(const uint64_t& op_id, 
          const string& k,
          string* v);

  void OnNextCommand(Marshallable& m);

  shared_ptr<KvClient> CreateClient();
};

}; // namespace janus