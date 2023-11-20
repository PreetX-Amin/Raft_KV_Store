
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

void RaftServiceImpl::HandleDryRun(const uint64_t& term,
                                    const uint64_t& lastLogIndex,
                                    const uint64_t& lastLogTerm,
                                    bool_t *vote_granted,
                                    rrr::DeferredReply* defer) {
  /* Your code here */
  // Log_info("receive an rpc: request vote");
  *vote_granted = false;
  if (svr_->shutdown_) {
    defer->reply();
    return;
  }
  uint64_t svr_last_log_index = svr_->log_.size()+svr_->ss_index_;
  uint64_t svr_last_log_term = (!svr_->log_terms_.empty())?svr_->log_terms_.back():svr_->ss_term_;
  if (term<svr_->term_) {
    defer->reply();
    return;
  }

  if (lastLogTerm>svr_last_log_term || (lastLogTerm==svr_last_log_term && lastLogIndex>=svr_last_log_index)) {
    // Log_info("%lu vote for %lu", svr_->loc_id_, candidateId);
    *vote_granted = true;
  }
  defer->reply();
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
  if (svr_->shutdown_) {
    defer->reply();
    return;
  }
  uint64_t svr_last_log_index = svr_->log_.size()+svr_->ss_index_;
  uint64_t svr_last_log_term = (!svr_->log_terms_.empty())?svr_->log_terms_.back():svr_->ss_term_;
  if (term<svr_->term_) {
    defer->reply();
    return;
  }
  if(term>svr_->term_) {
    svr_->term_ = term;
    svr_->voted_for_ = (uint64_t)NULL;
    // svr_->Persist();
  }
  if (svr_->voted_for_==(uint64_t)NULL || svr_->voted_for_==candidateId) {
    if (lastLogTerm>svr_last_log_term || (lastLogTerm==svr_last_log_term && lastLogIndex>=svr_last_log_index)) {
      // Log_info("%lu vote for %lu", svr_->loc_id_, candidateId);
      svr_->voted_for_ = candidateId;
      *vote_granted = true;
      svr_->term_ = term;
      svr_->Persist();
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
  *svr_term = svr_->term_;
  if (svr_->shutdown_) {
    defer->reply();
    return;
  }
  // Log_info("%d", *svr_->is_leader_);
  uint64_t svr_last_log_index = svr_->log_.size()+svr_->ss_index_;
  uint64_t svr_last_log_term = (!svr_->log_terms_.empty())?svr_->log_terms_.back():svr_->ss_term_;
  if (term<svr_->term_) {
    defer->reply();
    return;
  }

  svr_->recieved_rcp_ = true;
  
  if (term>svr_->term_) {
    svr_->term_ = term;
    svr_->is_leader_ = false;
    svr_->Persist();
  }

  // Log_debug("prevLogIndex: %lu, prevLogTerm: %lu", prevLogIndex, prevLogTerm);
  // Log_debug("svr_last_log_index: %lu, svr_last_log_term: %lu", svr_last_log_index, svr_last_log_term);
  // Log_debug("svr ss_index: %lu svr ss_term: %lu", svr_->ss_index_, svr_->ss_term_);
  // Log_debug("log size: %lu", svr_->log_terms_.size());
  // uint64_t svr_prev_log_term = (prevLogIndex)?svr_->log_terms_[prevLogIndex-1]:0;
  uint64_t svr_prev_log_term = (prevLogIndex>svr_->ss_index_)?svr_->log_terms_[prevLogIndex-svr_->ss_index_-1]:svr_->ss_term_;
  // Log_debug("svr_prev_log_term: %lu", svr_prev_log_term);
  if (prevLogIndex>svr_last_log_index || svr_prev_log_term!=prevLogTerm) {
    defer->reply();
    return;
  }

  *success = true;
  if (entries.empty()) {
    if(leaderCommit>svr_->commit_index_) {
      svr_->commit_index_ = std::min(leaderCommit, svr_->log_.size());
      if (svr_->commit_index_>svr_->last_applied_) {
        auto old_last_applied = svr_->last_applied_;
        // svr_->last_applied_ = svr_->commit_index_;
        // Log_debug("last_applied: %lu", svr_->last_applied_);
        for (int i=old_last_applied-svr_->ss_index_; i<svr_->commit_index_-svr_->ss_index_; i++) {
          if(svr_->shutdown_) break;
          // Log_debug("apply log %lu", i+svr_->ss_index_);
          // if (svr_->log_[i].sp_data_->kind_ == MarshallDeputy::CMD_NOOP) continue;
          svr_->last_applied_++;
          svr_->app_next_(*svr_->log_[i].sp_data_);
        }
      }
      svr_->Persist();
    }
    defer->reply();
    return;
  }

  if (prevLogIndex<svr_->ss_index_) {
    defer->reply();
    return;
  }

  if (svr_prev_log_term==prevLogTerm) {
    // Log_info("prevLogIndex: %lu, prevLogTerm: %lu", prevLogIndex, prevLogTerm);
    svr_->log_.erase(svr_->log_.begin()+prevLogIndex-svr_->ss_index_, svr_->log_.end());
    svr_->log_terms_.erase(svr_->log_terms_.begin()+prevLogIndex-svr_->ss_index_, svr_->log_terms_.end());
    for (int i=0; i<entries.size(); i++) {
      svr_->log_.push_back(entries[i]);
      svr_->log_terms_.push_back(entry_terms[i]);
    }
    svr_->commit_index_ = std::min(leaderCommit, svr_->log_.size());
    if (svr_->commit_index_>svr_->last_applied_) {
      auto old_last_applied = svr_->last_applied_;
      // svr_->last_applied_ = svr_->commit_index_;
      // Log_debug("last_applied: %lu", svr_->last_applied_);
      for (int i=old_last_applied-svr_->ss_index_; i<svr_->commit_index_-svr_->ss_index_; i++) {
        if(svr_->shutdown_) break;
        // Log_debug("apply log %lu", i+svr_->ss_index_);
        // if (svr_->log_[i].sp_data_->kind_ == MarshallDeputy::CMD_NOOP) continue;
        svr_->last_applied_++;
        svr_->app_next_(*svr_->log_[i].sp_data_);
      }
    }
    svr_->Persist();
    // Log_info("commit index: %lu", svr_->commit_index_);
  }
  defer->reply();
}

void RaftServiceImpl::HandleInstallSnapshot(const uint64_t& term,
                                            const uint64_t& lastIncludedIndex,
                                            const uint64_t& lastIncludedTerm,
                                            const MarshallDeputy& snapshot,
                                            uint64_t *svr_term,
                                            bool_t *success,
                                            rrr::DeferredReply* defer) {
  /* Your code here */
  std::lock_guard<std::recursive_mutex> lock(svr_->mtx_);
  Log_debug("receive an rpc: install snapshot");
  *success = false;
  *svr_term = svr_->term_;
  if (svr_->shutdown_) {
    defer->reply();
    return;
  }
  if (term<svr_->term_) {
    defer->reply();
    return;
  }
  svr_->recieved_rcp_ = true;
  if (term>svr_->term_) {
    svr_->term_ = term;
    svr_->is_leader_ = false;
    svr_->next_index_.clear();
    svr_->match_index_.clear();
    // svr_->Persist();
  }
  *success = true;
  if (lastIncludedIndex<=svr_->ss_index_) {
    defer->reply();
    return;
  }
  if (lastIncludedIndex>svr_->last_applied_) {
    svr_->commit_index_ = lastIncludedIndex;
    svr_->last_applied_ = lastIncludedIndex;
  }
  for (auto log: svr_->log_) {
    log.sp_data_.reset();
  }
  svr_->log_.clear();
  svr_->log_terms_.clear();
  svr_->ss_term_ = lastIncludedTerm;
  svr_->ss_index_ = lastIncludedIndex;
  // Log_debug("kind: %d", snapshot.sp_data_->kind_);
  svr_->app_next_(*snapshot.sp_data_);
  svr_->Persist();
  defer->reply();
  Log_debug("log size: %lu", svr_->log_.size());
  Log_debug("Done installing snapshot");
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
