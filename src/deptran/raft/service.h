#pragma once

#include "__dep__.h"
#include "constants.h"
#include "../rcc/graph.h"
#include "../rcc/graph_marshaler.h"
#include "../command.h"
#include "deptran/procedure.h"
#include "../command_marshaler.h"
#include "raft_rpc.h"
#include "server.h"
#include "macros.h"

class SimpleCommand;
namespace janus {

class TxLogServer;
class RaftServer;
class RaftServiceImpl : public RaftService {
 public:
  RaftServer* svr_;
  RaftServiceImpl(TxLogServer* sched);

  RpcHandler(RequestVote, 5,
             const uint64_t&, term,
             const uint64_t&, candidateId,
             const uint64_t&, lastLogIndex,
             const uint64_t&, lastLogTerm,
             bool_t*, vote_granted) {
    *vote_granted = false;
  }

  RpcHandler(DryRun, 4,
             const uint64_t&, term,
             const uint64_t&, lastLogIndex,
             const uint64_t&, lastLogTerm,
             bool_t*, vote_granted) {
    *vote_granted = false;
  }

  RpcHandler(AppendEntries, 8,
             const uint64_t&, term,
             const uint64_t&, prevLogIndex,
             const uint64_t&, prevLogTerm,
             const vector<MarshallDeputy>&, entries,
             const vector<uint64_t>&, entry_terms,
             const uint64_t&, leaderCommit,
             uint64_t*, svr_term,
             bool_t*, success) {
    *svr_term = 0;
    *success = false;
  }

  RpcHandler(InstallSnapshot, 6,
             const uint64_t&, term,
             const uint64_t&, lastIncludedIndex,
             const uint64_t&, lastIncludedTerm,
             const MarshallDeputy&, snapshot,
             uint64_t*, svr_term,
             bool_t*, success) {
    *svr_term = 0;
    *success = false;
  }

  RpcHandler(HelloRpc, 2, const string&, req, string*, res) {
    *res = "error"; 
  };

};

} // namespace janus
