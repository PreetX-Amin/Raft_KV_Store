#pragma once

#include "../__dep__.h"
#include "../constants.h"
#include "../communicator.h"
// #include "server.h"
// #include <vector>

namespace janus {

// struct LogEntries {
//   uint64_t term;
//   uint64_t index;
//   shared_ptr<Marshallable> cmd;
// };

class TxData;

class RaftCommo : public Communicator {

 public:
  RaftCommo() = delete;
  RaftCommo(PollMgr*);

  void SendDryRun(parid_t par_id,
                  siteid_t site_id,
                  uint64_t term,
                  uint64_t lastLogIndex,
                  uint64_t lastLogTerm,
                  bool_t &vote_granted,
                  bool_t &success);

  void SendRequestVote(parid_t par_id,
                       siteid_t site_id,
                       uint64_t term,
                       uint64_t candidateId,
                       uint64_t lastLogIndex,
                       uint64_t lastLogTerm,
                       bool_t &vote_granted,
                       bool_t &success);

  void SendAppendEntries(parid_t par_id,
                         siteid_t site_id,
                         uint64_t term,
                         uint64_t prevLogIndex,
                         uint64_t prevLogTerm,
                         const vector<MarshallDeputy>& entries,
                         const vector<uint64_t>& entry_terms,
                         uint64_t leaderCommit,
                         uint64_t& svr_term,
                         bool_t& success);

  void SendInstallSnapshot(parid_t par_id,
                           siteid_t site_id,
                           uint64_t term,
                           uint64_t lastIncludedIndex,
                           uint64_t lastIncludedTerm,
                           const MarshallDeputy& snapshot,
                           uint64_t& svr_term,
                           bool_t& success);

  shared_ptr<IntEvent> 
  SendString(parid_t par_id, siteid_t site_id, const string& msg, string* res);

  /* Do not modify this class below here */

  friend class FpgaRaftProxy;
 public:
#ifdef RAFT_TEST_CORO
  std::recursive_mutex rpc_mtx_ = {};
  uint64_t rpc_count_ = 0;
#endif
};

} // namespace janus

