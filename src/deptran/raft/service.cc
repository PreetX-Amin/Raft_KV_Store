
#include "../marshallable.h"
#include "service.h"
#include "server.h"

namespace janus {

RaftServiceImpl::RaftServiceImpl(TxLogServer *sched)
    : svr_((RaftServer*)sched) {
	struct timespec curr_time;
	clock_gettime(CLOCK_MONOTONIC_RAW, &curr_time);
	srand(curr_time.tv_nsec);
}


void RaftServiceImpl::HandleRequestVote(const uint64_t& term,
                                        const uint64_t& candidateId,
                                        const uint64_t& lastLogIndex,
                                        const uint64_t& lastLogTerm,
                                        bool_t *vote_granted,
                                        rrr::DeferredReply* defer) {
  /* Your code here */
  // Log_info("receive an rpc: request vote");
  svr_->recieved_rcp_ = true;
  *vote_granted = false;
  LogEntries lastLog = svr_->log_->back();
  if (term<*svr_->term_) {
    defer->reply();
    return;
  }
  if(term>*svr_->term_) {
    *svr_->term_ = term;
    *svr_->voted_for_ = (uint64_t)NULL;
  }
  if (*svr_->voted_for_==(uint64_t)NULL || *svr_->voted_for_==candidateId) {
    if (lastLogTerm>lastLog.term || (lastLogTerm==lastLog.term && lastLogIndex>=lastLog.index)) {
      // Log_info("%lu vote for %lu", svr_->loc_id_, candidateId);
      *svr_->voted_for_ = candidateId;
      *vote_granted = true;
      *svr_->term_ = term;
    }
  }
  defer->reply();
}

void RaftServiceImpl::HandleHeartBeat(bool_t *followerResponseOK,
                                          rrr::DeferredReply* defer) {
  /* Your code here */
  // Log_info("receive an rpc: heartbeat");
  svr_->recieved_rcp_ = true;
  *followerResponseOK = true;
  defer->reply();
  return;

  // if (term<*svr_->term_) {
  //   defer->reply();
  //   return;
  // }
  // *svr_->term_ = term;
  // if (prevLogIndex>=svr_->log_->size()) {
  //   defer->reply();
  //   return;
  // }
  // if (prevLogIndex>=0 && (*svr_->log_)[prevLogIndex].term!=prevLogTerm) {
  //   defer->reply();
  //   return;
  // }
  // if (entries.size()>0) {
  //   svr_->log_->erase(svr_->log_->begin()+prevLogIndex+1, svr_->log_->end());
  //   svr_->log_->insert(svr_->log_->end(), entries.begin(), entries.end());
  // }
  // if (leaderCommit>svr_->commit_index_) {
  //   svr_->commit_index_ = std::min(leaderCommit, svr_->log_->size()-1);
  // }
  // *success = true;
  // defer->reply();
}

void RaftServiceImpl::HandleAppendEntries(const uint64_t& term,
                                          const uint64_t& prevLogIndex,
                                          const uint64_t& prevLogTerm,
                                          const vector<MarshallDeputy>& entries,
                                          const uint64_t& leaderCommit,
                                          uint64_t *svr_term,
                                          bool_t *success,
                                          rrr::DeferredReply* defer) {

  /* Your code here */
  // Log_info("receive an rpc: append entries");
  *success = false;
  if (term<*svr_->term_) {
    defer->reply();
    return;
  }
  if (entries.empty()) {
    svr_->recieved_rcp_ = true;
    defer->reply();
    return;
  }
}

// void RaftServiceImpl::HandleAppendEntries(const MarshallDeputy& md_cmd,
//                                           bool_t *followerAppendOK,
//                                           rrr::DeferredReply* defer) {
//   /* Your code here */
//   std::shared_ptr<Marshallable> cmd = const_cast<MarshallDeputy&>(md_cmd).sp_data_;
//   LogEntries new_entry;
//   new_entry.term = *svr_->term_;
//   new_entry.index = svr_->log_->size();
//   new_entry.cmd = cmd;
//   svr_->log_->push_back(new_entry);
//   svr_->commit_index_ = new_entry.index;
//   svr_->last_applied_ = new_entry.index;
//   *followerAppendOK = true;
//   Log_info("receive an rpc: %s", cmd->ToString().c_str());
//   defer->reply();
// }

void RaftServiceImpl::HandleHelloRpc(const string& req,
                                     string* res,
                                     rrr::DeferredReply* defer) {
  /* Your code here */
  Log_info("receive an rpc: %s", req.c_str());
  *res = "world";
  defer->reply();
}

} // namespace janus;
