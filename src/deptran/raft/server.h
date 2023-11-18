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
  uint64_t term_=uint64_t(NULL);
  uint64_t voted_for_=uint64_t(NULL);
  uint64_t last_applied_=0;
  uint64_t ss_term_=uint64_t(NULL);
  uint64_t ss_index_=uint64_t(NULL);
  vector<MarshallDeputy> log_{};
  vector<uint64_t> log_terms_{};
  // vector<uint64_t> log_indexes_{};
  Marshal& ToMarshal(Marshal& m) const override;
  Marshal& FromMarshal(Marshal& m) override;
};

class RaftSnapShotMarshallable : public Marshallable {
 public:
  RaftSnapShotMarshallable() : Marshallable(MarshallDeputy::CMD_SNAPSHOT) {} 
  uint64_t ss_term_=uint64_t(NULL);
  uint64_t ss_index_=uint64_t(NULL);
  vector<string> keys{};
  vector<string> values{};
  vector<uint64_t> oid_vec{};
  // vector<uint64_t> log_indexes_{};
  Marshal& ToMarshal(Marshal& m) const override;
  Marshal& FromMarshal(Marshal& m) override;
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
  vector<uint64_t> log_indexes_;

  /* Volatile State */
  uint64_t commit_index_;
  uint64_t last_applied_;
  uint64_t ss_term_;
  uint64_t ss_index_;

  /* Volatile State on Leaders */
  map<locid_t, uint64_t> next_index_;
  map<locid_t, uint64_t> match_index_;

  /* Election variables */
  bool recieved_rcp_;
  bool is_leader_;

  /* Shutdown Flag */
  bool shutdown_;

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
  void SaveStateAndSnapshot(vector<string> keys, vector<string> values, vector<uint64_t> oid_vec, uint64_t last_applied);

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
