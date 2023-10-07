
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
  uint64_t svr_last_log_index = svr_->log_->size()-1;
  uint64_t svr_last_log_term = svr_->log_terms_->back();
  if (term<*svr_->term_) {
    defer->reply();
    return;
  }
  if(term>*svr_->term_) {
    *svr_->term_ = term;
    *svr_->voted_for_ = (uint64_t)NULL;
  }
  if (*svr_->voted_for_==(uint64_t)NULL || *svr_->voted_for_==candidateId) {
    if (lastLogTerm>svr_last_log_term || (lastLogTerm==svr_last_log_term && lastLogIndex>=svr_last_log_index)) {
      // Log_info("%lu vote for %lu", svr_->loc_id_, candidateId);
      *svr_->voted_for_ = candidateId;
      *vote_granted = true;
      *svr_->term_ = term;
    }
  }
  defer->reply();
}

void RaftServiceImpl::HandleAppendEntries(const uint64_t& term,
                                          const uint64_t& prevLogIndex,
                                          const uint64_t& prevLogTerm,
                                          const vector<MarshallDeputy>& entries,
                                          const vector<uint64_t>& entry_terms,
                                          const uint64_t& leaderCommit,
                                          uint64_t *svr_term,
                                          bool_t *success,
                                          rrr::DeferredReply* defer) {

  /* Your code here */
  // Log_info("receive an rpc: append entries");
  std::lock_guard<std::recursive_mutex> lock(svr_->mtx_);
  *success = false;
  *svr_term = *svr_->term_;
  // Log_info("%d", *svr_->is_leader_);
  if (term<*svr_->term_) {
    defer->reply();
    return;
  }

  if (term>*svr_->term_) {
    *svr_->term_ = term;
    *svr_->is_leader_ = false;
  }

  svr_->recieved_rcp_ = true;
  if (prevLogIndex>=svr_->log_->size() || (*svr_->log_terms_)[prevLogIndex]!=prevLogTerm) {
    defer->reply();
    return;
  }

  *success = true;
  if (entries.empty()) {
    if(leaderCommit>svr_->commit_index_) {
      svr_->commit_index_ = std::min(leaderCommit, svr_->log_->size()-1);
      if (svr_->commit_index_>svr_->last_applied_) {
        auto old_last_applied = svr_->last_applied_;
        svr_->last_applied_ = svr_->commit_index_;
        for (int i=old_last_applied+1; i<=svr_->last_applied_; i++) {
          if((*svr_->log_)[i]==nullptr) continue;
          if ((*svr_->log_)[i]->sp_data_!=nullptr) {
            svr_->app_next_(*(*svr_->log_)[i]->sp_data_);
          }
        }
      }
    }
    defer->reply();
    return;
  }


  if ((*svr_->log_terms_)[prevLogIndex]==prevLogTerm) {
    // Log_info("prevLogIndex: %lu, prevLogTerm: %lu", prevLogIndex, prevLogTerm);
    svr_->log_->erase(svr_->log_->begin()+prevLogIndex+1, svr_->log_->end());
    svr_->log_terms_->erase(svr_->log_terms_->begin()+prevLogIndex+1, svr_->log_terms_->end());
    for (int i=0; i<entries.size(); i++) {
      MarshallDeputy* cmd = new MarshallDeputy(entries[i].sp_data_);
      svr_->log_->push_back(cmd);
      svr_->log_terms_->push_back(entry_terms[i]);
    }
    svr_->commit_index_ = std::min(leaderCommit, svr_->log_->size()-1);
    if (svr_->commit_index_>svr_->last_applied_) {
      auto old_last_applied = svr_->last_applied_;
      svr_->last_applied_ = svr_->commit_index_;
      for (int i=old_last_applied+1; i<=svr_->last_applied_; i++) {
        if((*svr_->log_)[i]==nullptr) continue;
        if ((*svr_->log_)[i]->sp_data_!=nullptr) {
          svr_->app_next_(*(*svr_->log_)[i]->sp_data_);
        }
      }
    }
    // Log_info("commit index: %lu", svr_->commit_index_);
  }
  defer->reply();
}

void RaftServiceImpl::HandleHelloRpc(const string& req,
                                     string* res,
                                     rrr::DeferredReply* defer) {
  /* Your code here */
  Log_info("receive an rpc: %s", req.c_str());
  *res = "world";
  defer->reply();
}

} // namespace janus;
