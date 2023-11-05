#pragma once

#include "../__dep__.h"
#include "../constants.h"
#include "../scheduler.h"
#include "../classic/tpc_command.h"
#include "commo.h"
#include "persister.h"

namespace janus {

#define HEARTBEAT_INTERVAL 100000

class RaftServerStateMarshallable : public Marshallable {
 public:
  RaftServerStateMarshallable() : Marshallable(MarshallDeputy::CMD_STATE) {} 
  vector<string> data_{};
  Marshal& ToMarshal(Marshal& m) const override {
    int32_t sz = data_.size();
    m << sz;
    for (auto& str : data_) {
      m << str;
    }
    return m;
  }

  Marshal& FromMarshal(Marshal& m) override {
    int32_t sz;
    m >> sz;
    data_.resize(sz, "");
    for (auto& str : data_) {
      string s;
      m >> s;
      Log_debug(s.c_str());
      str = s;
    }
    return m;
  }
};

class RaftLogMarshallable : public Marshallable {
 public:
  RaftLogMarshallable() : Marshallable(MarshallDeputy::UNKNOWN) {} 
  // vector<string> data_{};
  shared_ptr<Marshallable> cmd = nullptr;
  uint64_t term = (uint64_t)NULL;
  uint64_t index= (uint64_t)NULL;

  Marshal& ToMarshal(Marshal& m) const override {
    cmd->ToMarshal(m);
    m << term;
    m << index;
    // int32_t sz = data_.size();
    // m << sz;
    // for (auto& str : data_) {
    //   m << str;
    // }
    return m;
  }

  Marshal& FromMarshal(Marshal& m) override {
    m >> index;
    m >> term;
    cmd->FromMarshal(m);
    // int32_t sz;
    // m >> sz;
    // data_.resize(sz, "");
    // for (auto& str : data_) {
    //   string s;
    //   m >> s;
    //   Log_debug(s.c_str());
    //   str = s;
    // }
    return m;
  }
};

class RaftServer : public TxLogServer {
 public:
   shared_ptr<Persister> persister;
  /* Your data here */
  /* Persistant State */
  uint64_t term_;
  uint64_t voted_for_;
  vector<MarshallDeputy> log_;
  vector<uint64_t> log_terms_;

  /* Volatile State */
  uint64_t commit_index_;
  uint64_t last_applied_;

  /* Volatile State on Leaders */
  map<locid_t, uint64_t> next_index_;
  map<locid_t, uint64_t> match_index_;

  /*Election variables*/
  bool recieved_rcp_;
  bool is_leader_;

  /* Your functions here */
  bool RequestVote();
  void AppendEntries();

  /* do not modify this class below here */

 public:
  RaftServer(Frame *frame, shared_ptr<Persister> persister) ;
  ~RaftServer() ;

  bool Start(shared_ptr<Marshallable> &cmd, uint64_t *index, uint64_t *term);
  void GetState(bool *is_leader, uint64_t *term);
  void Persist();
  void ReadPersist();

 private:
  bool disconnected_ = false;
  void Setup();
  void Shutdown();

 public:
  void SyncRpcExample();
  void Disconnect(const bool disconnect = true);
  void Reconnect() {
    Disconnect(false);
  }
  bool IsDisconnected();

  virtual bool HandleConflicts(Tx& dtxn,
                               innid_t inn_id,
                               vector<string>& conflicts) {
    verify(0);
  };
  RaftCommo* commo() {
    return (RaftCommo*)commo_;
  }
};
} // namespace janus
