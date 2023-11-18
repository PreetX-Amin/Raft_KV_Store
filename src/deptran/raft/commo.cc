
#include "commo.h"
#include "../rcc/graph.h"
#include "../rcc/graph_marshaler.h"
#include "../command.h"
#include "../procedure.h"
#include "../command_marshaler.h"
#include "raft_rpc.h"
#include "macros.h"
#include "server.h"

namespace janus {

RaftCommo::RaftCommo(PollMgr* poll) : Communicator(poll) {
}

void RaftCommo::SendDryRun(parid_t par_id,
                                siteid_t site_id,
                                uint64_t term,
                                uint64_t lastLogIndex,
                                uint64_t lastLogTerm,
                                bool_t &vote_granted,
                                bool_t &success) {
  /*
   * Example code for sending a single RPC to server at site_id
   * You may modify and use this function or just use it as a reference
   */

  auto proxies = rpc_par_proxies_[par_id];
  for (auto& p : proxies) {
    if (p.first == site_id) {
      RaftProxy *proxy = (RaftProxy*) p.second;
      FutureAttr fuattr;
      fuattr.callback = [site_id, &vote_granted, &success](Future* fu) {
        fu->get_reply() >> vote_granted;
        success = true;
        // Log_info("receive an rpc: request vote from site %lu: %d", site_id, vote_granted);
      };
      /* wrap Marshallable in a MarshallDeputy to send over RPC */
      // Log_info("send an rpc: term: %lu, candidateId: %lu, lastLogIndex: %lu, lastLogTerm: %lu", term, candidateId, lastLogIndex, lastLogTerm);
      Call_Async(proxy, DryRun, term, lastLogIndex, lastLogTerm, fuattr);
    }
  }
}

void RaftCommo::SendRequestVote(parid_t par_id,
                                siteid_t site_id,
                                uint64_t term,
                                uint64_t candidateId,
                                uint64_t lastLogIndex,
                                uint64_t lastLogTerm,
                                bool_t &vote_granted,
                                bool_t &success) {
  /*
   * Example code for sending a single RPC to server at site_id
   * You may modify and use this function or just use it as a reference
   */

  auto proxies = rpc_par_proxies_[par_id];
  for (auto& p : proxies) {
    if (p.first == site_id) {
      RaftProxy *proxy = (RaftProxy*) p.second;
      FutureAttr fuattr;
      fuattr.callback = [site_id, &vote_granted, &success](Future* fu) {
        fu->get_reply() >> vote_granted;
        success = true;
        // Log_info("receive an rpc: request vote from site %lu: %d", site_id, vote_granted);
      };
      /* wrap Marshallable in a MarshallDeputy to send over RPC */
      // Log_info("send an rpc: term: %lu, candidateId: %lu, lastLogIndex: %lu, lastLogTerm: %lu", term, candidateId, lastLogIndex, lastLogTerm);
      Call_Async(proxy, RequestVote, term, candidateId, lastLogIndex, lastLogTerm, fuattr);
    }
  }
}

void RaftCommo::SendAppendEntries(parid_t par_id,
                                  siteid_t site_id,
                                  uint64_t term,
                                  uint64_t prevLogIndex,
                                  uint64_t prevLogTerm,
                                  const vector<MarshallDeputy>& entries,
                                  const vector<uint64_t>& entry_terms,
                                  uint64_t leaderCommit,
                                  uint64_t& svr_term, 
                                  bool_t& success) {
  /*
   * More example code for sending a single RPC to server at site_id
   * You may modify and use this function or just use it as a reference
   */
  auto proxies = rpc_par_proxies_[par_id];
  for (auto& p : proxies) {
    if (p.first == site_id) {
      RaftProxy *proxy = (RaftProxy*) p.second;
      FutureAttr fuattr;
      fuattr.callback = [&svr_term, &success](Future* fu) {
        fu->get_reply() >> svr_term;
        fu->get_reply() >> success;
      };
      /* wrap Marshallable in a MarshallDeputy to send over RPC */
      Call_Async(proxy, AppendEntries, term, prevLogIndex, prevLogTerm, entries, entry_terms, leaderCommit, fuattr);
    }
  }
}

void RaftCommo::SendInstallSnapshot(parid_t par_id,
                                    siteid_t site_id,
                                    uint64_t term,
                                    uint64_t lastIncludedIndex,
                                    uint64_t lastIncludedTerm,
                                    const MarshallDeputy& snapshot,
                                    uint64_t& svr_term,
                                    bool_t& success) {
  /*
   * More example code for sending a single RPC to server at site_id
   * You may modify and use this function or just use it as a reference
   */
  auto proxies = rpc_par_proxies_[par_id];
  for (auto& p : proxies) {
    if (p.first == site_id) {
      RaftProxy *proxy = (RaftProxy*) p.second;
      FutureAttr fuattr;
      fuattr.callback = [&svr_term, &success](Future* fu) {
        fu->get_reply() >> svr_term;
        fu->get_reply() >> success;
      };
      /* wrap Marshallable in a MarshallDeputy to send over RPC */
      Call_Async(proxy, InstallSnapshot, term, lastIncludedIndex, lastIncludedTerm, snapshot, fuattr);
    }
  }
}

shared_ptr<IntEvent> 
RaftCommo::SendString(parid_t par_id, siteid_t site_id, const string& msg, string* res) {
  auto proxies = rpc_par_proxies_[par_id];
  auto ev = Reactor::CreateSpEvent<IntEvent>();
  for (auto& p : proxies) {
    if (p.first == site_id) {
      RaftProxy *proxy = (RaftProxy*) p.second;
      FutureAttr fuattr;
      fuattr.callback = [res,ev](Future* fu) {
        fu->get_reply() >> *res;
        ev->Set(1);
      };
      /* wrap Marshallable in a MarshallDeputy to send over RPC */
      Call_Async(proxy, HelloRpc, msg, fuattr);
    }
  }
  return ev;
}


} // namespace janus
