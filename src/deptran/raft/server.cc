

#include "server.h"
// #include "paxos_worker.h"
#include "exec.h"
#include "frame.h"
#include "coordinator.h"
#include "../classic/tpc_command.h"


namespace janus {

static int volatile x1 =
    MarshallDeputy::RegInitializer(MarshallDeputy::CMD_STATE ,
                                     [] () -> Marshallable* {
                                       return new RaftServerStateMarshallable;
                                     });

static int volatile x2 =
    MarshallDeputy::RegInitializer(MarshallDeputy::CMD_SNAPSHOT  ,
                                     [] () -> Marshallable* {
                                       return new RaftSnapShotMarshallable;
                                     });

Marshal& RaftServerStateMarshallable::ToMarshal(Marshal& m) const {
  m << this->term_;
  m << this->voted_for_;
  m << this->last_applied_;
  m << this->ss_term_;
  m << this->ss_index_;
  m << this->log_terms_;
  m << this->log_;
  
  return m;
}

Marshal& RaftServerStateMarshallable::FromMarshal(Marshal& m) {
  m >> this->term_;
  m >> this->voted_for_;
  m >> this->last_applied_;
  m >> this->ss_term_;
  m >> this->ss_index_;
  m >> this->log_terms_;
  m >> this->log_;

  return m;
}

Marshal& RaftSnapShotMarshallable::ToMarshal(Marshal& m) const {
  m << this->ss_term_;
  m << this->ss_index_;
  m << this->keys;
  m << this->values;
  m << this->oid_vec;
  
  return m;
}

Marshal& RaftSnapShotMarshallable::FromMarshal(Marshal& m) {
  m >> this->ss_term_;
  m >> this->ss_index_;
  m >> this->keys;
  m >> this->values;
  m >> this->oid_vec;

  return m;
}


RaftServer::RaftServer(Frame * frame, shared_ptr<Persister> persister_) {
  frame_ = frame ;
  persister = persister_;
  /* Your code here for server initialization. Note that this function is 
     called in a different OS thread. Be careful about thread safety if 
     you want to initialize variables here. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  
  /* Persistant State */
  term_ = 0;
  voted_for_ = (uint64_t)NULL;
  log_ = vector<MarshallDeputy>();
  log_terms_ = vector<uint64_t>();
  log_indexes_ = vector<uint64_t>();

  /* Volatile State */
  commit_index_ = 0;
  last_applied_ = 0;
  ss_term_ = 0;
  ss_index_ = 0;
  // partition_id_ = 0;

  if (persister->RaftStateSize()!=-1) {
    this->ReadPersist();
  }

  /* Volatile State on Leaders */
  next_index_ = map<locid_t, uint64_t>();
  match_index_ = map<locid_t, uint64_t>();

  /* Election variables */
  recieved_rcp_ = false;
  is_leader_ = false;

  /* Shutdown Flag */
  shutdown_ = false;
}

RaftServer::~RaftServer() {
  /* Your code here for server teardown */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  for (auto l : this->log_) {
    l.sp_data_.reset();
  }
  this->log_.clear();
  this->log_terms_.clear();
  this->log_indexes_.clear();
}

void RaftServer::Setup() {
  /* Your code here for server setup. Due to the asynchronous nature of the 
     framework, this function could be called after a RPC handler is triggered. 
     Your code should be aware of that. This function is always called in the 
     same OS thread as the RPC handlers. */
  // SyncRpcExample();
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  // Log_info("RaftServer::RaftServer()");
  Log_debug("partition_id: %lu, site_id: %lu", partition_id_, site_id_);

  Coroutine::CreateRun([this](){
    /*Emplement election timeout*/
    while(true) {
      if (this->shutdown_) {
        break;
      }
      if (this->is_leader_) {
        this->AppendEntries();
        // Coroutine::Sleep(HEARTBEAT_INTERVAL);
        continue;
      }
      /*Election timeout*/
      int timeout = (rand() % 10)*HEARTBEAT_INTERVAL + 10*HEARTBEAT_INTERVAL;
      Coroutine::Sleep(timeout);
      if (this->shutdown_) {
        break;
      }
      /*Start election only if not recieved any message from leader*/
      if (!this->recieved_rcp_) {
        // if(this->site_id_!=0) continue;
        // Log_info("%d start election", this->site_id_);
        if(this->RequestVote() && !this->recieved_rcp_) {
          this->is_leader_ = true;
          this->next_index_.clear();
          this->match_index_.clear();
          for (auto p : this->commo()->rpc_par_proxies_[this->partition_id_]) {
            if (p.first == this->site_id_) {
              continue;
            }
            this->next_index_[p.first] = this->log_.size()+1;
            this->match_index_[p.first] = 0;
          }
          Log_debug("%d become leader", this->site_id_);
        }
      } else {
        this->recieved_rcp_ = false;
        continue;
      }
    }
  });
}

void RaftServer::Shutdown() {
  /* Your code here for server shutdown */
  // std::lock_guard<std::recursive_mutex> lock(mtx_);
  this->shutdown_ = true;
  Coroutine::Sleep(30*HEARTBEAT_INTERVAL);
  this->Persist();
}

void RaftServer::Persist() {
  /* Your code here for persisting raft state */
  auto cmd = std::make_shared<RaftServerStateMarshallable>();
  cmd->term_ = this->term_;
  cmd->voted_for_ = this->voted_for_;
  cmd->ss_term_ = this->ss_term_;
  cmd->ss_index_ = this->ss_index_;
  cmd->log_ = this->log_;
  cmd->log_terms_ = this->log_terms_;
  // cmd->log_indexes_ = this->log_indexes_;
  cmd->last_applied_ = this->last_applied_;

  auto cmd_ptr = dynamic_pointer_cast<Marshallable>(cmd);
  // Log_info("persist %d", cmd_ptr->kind_);
  this->persister->SaveRaftState(cmd_ptr);
}

void RaftServer::ReadPersist() {
  /* Your code here for reading persisted raft state */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  auto read = this->persister->ReadRaftState();
  auto cmd_ptr = (RaftServerStateMarshallable*)&(*read);
  this->term_ = cmd_ptr->term_;
  this->voted_for_ = cmd_ptr->voted_for_;
  this->ss_term_ = cmd_ptr->ss_term_;
  this->ss_index_ = cmd_ptr->ss_index_;
  this->log_ = cmd_ptr->log_;
  this->last_applied_ = cmd_ptr->last_applied_;
  this->commit_index_ = this->last_applied_;
  this->log_terms_ = cmd_ptr->log_terms_;
  // this->log_indexes_ = cmd_ptr->log_indexes_;
}

void RaftServer::SaveStateAndSnapshot(vector<string> keys, vector<string> values, vector<uint64_t> oid_vec, uint64_t last_applied) {
  /* Your code here for reading persisted raft state */
  // std::lock_guard<std::recursive_mutex> lock(mtx_);

  if (!this->is_leader_) {
    return;
  }
  auto cmd = std::make_shared<RaftSnapShotMarshallable>();
  cmd->keys = keys;
  cmd->values = values;
  auto index = last_applied - this->ss_index_;
  if (index==0) {
    return;
  }
  Log_debug("ss_index0: %lu, last_applied: %lu", this->ss_index_, last_applied);
  Log_debug("ss_term0: %lu, last_applied_term: %lu", this->ss_term_, this->log_terms_[index-1]);
  cmd->ss_term_ = this->log_terms_[index-1];
  this->ss_term_ = cmd->ss_term_;
  cmd->ss_index_ = last_applied;
  this->ss_index_ = cmd->ss_index_;
  cmd->oid_vec = oid_vec;

  auto cmd_ptr = dynamic_pointer_cast<Marshallable>(cmd);
  this->persister->SaveSnapshot(cmd_ptr);
  Log_debug("log size0: %lu", this->log_.size());
  Log_debug("log_terms size0: %lu", this->log_terms_.size());

  for (auto l = this->log_.begin(); l != this->log_.begin()+index; l++) {
    (*l).sp_data_.reset();
  }
  this->log_.erase(this->log_.begin(), this->log_.begin()+index);
  this->log_terms_.erase(this->log_terms_.begin(), this->log_terms_.begin()+index);

  Log_debug("index: %lu last_applied: %lu", index, last_applied);
  Log_debug("log size: %lu", this->log_.size());
  Log_debug("log_terms size: %lu", this->log_terms_.size());
  Log_debug("save snapshot: ss_index: %lu, ss_term: %lu", this->ss_index_, this->ss_term_);
  this->Persist();

  auto proxies = commo()->rpc_par_proxies_[partition_id_];
  for (auto p : proxies) {
    if (p.first == site_id_) {
      continue;
    }
    uint64_t site_id = p.first;
    Coroutine::CreateRun([this, site_id](){
      auto ss = this->persister->ReadSnapshot();
      auto snapshot = MarshallDeputy(ss);
      uint64_t term = this->term_;
      bool_t success = false;
      commo()->SendInstallSnapshot(partition_id_, site_id, this->term_, this->ss_index_, this->ss_term_, snapshot, term, success);
      Coroutine::Sleep(HEARTBEAT_INTERVAL);
      if (term > term_) {
        this->term_ = term;
        this->is_leader_ = false;
        this->Persist();
      }
      // Log_debug("success: %d", success);
      if (success) {
        this->next_index_[site_id] = this->ss_index_ + 1;
        this->match_index_[site_id] = this->ss_index_;
      }
    });
  }
  Coroutine::Sleep(HEARTBEAT_INTERVAL);
}

bool RaftServer::Start(shared_ptr<Marshallable> &cmd,
                       uint64_t *index,
                       uint64_t *term) {
  /* Your code here. This function can be called from another OS thread. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  if (!is_leader_) {
    return false;
  }

  MarshallDeputy new_entry = MarshallDeputy(cmd);
  this->log_.push_back(new_entry);
  this->log_terms_.push_back(this->term_);
  this->Persist();
  *index = this->ss_index_ + this->log_.size();
  *term = this->term_;
  return true;
}

void RaftServer::GetState(bool *is_leader, uint64_t *term) {
  /* Your code here. This function can be called from another OS thread. */
  *is_leader = this->is_leader_;
  *term = this->term_;
  return;
}

void RaftServer::AppendEntries() {
  /* Your code here. This function can be called from another OS thread. */
  // std::lock_guard<std::recursive_mutex> lock(mtx_);
  // Log_info("log size: %lu", this->log_->size());
  auto proxies = commo()->rpc_par_proxies_[partition_id_];
  for (auto p : proxies) {
    if (p.first == site_id_) {
      continue;
    }

    uint64_t site_id = p.first;
    Coroutine::CreateRun([this, site_id](){
      // Log_debug("site %lu next index: %lu, match index: %lu", p.first, this->next_index_[p.first], this->match_index_[p.first]);
      uint64_t prevLogIndex = this->next_index_[site_id] - 1;
      uint64_t prevLogTerm = (prevLogIndex>this->ss_index_)?(this->log_terms_)[prevLogIndex-this->ss_index_-1]:this->ss_term_;
      
      uint64_t leaderCommit = this->commit_index_;
      uint64_t term = this->term_;
      bool_t success = false;
      if (prevLogIndex == this->log_.size()+this->ss_index_) {
        // Log_debug("send an rpc: heartbeat");
        commo()->SendAppendEntries(partition_id_, site_id, term_, prevLogIndex, prevLogTerm, vector<MarshallDeputy>(), vector<uint64_t>(), leaderCommit, term, success);
        Coroutine::Sleep(HEARTBEAT_INTERVAL);
        if (term > term_) {
          this->term_ = term;
          this->is_leader_ = false;
          this->Persist();
        }
        return;
      }
      if (prevLogIndex < this->ss_index_) {
        // Log_debug("send an rpc: install snapshot");
        // Log_debug("ss_index: %lu, ss_term: %lu", this->ss_index_, this->ss_term_);
        // Log_debug("prevLogIndex: %lu, prevLogTerm: %lu", prevLogIndex, prevLogTerm);
        auto ss = this->persister->ReadSnapshot();

        auto snapshot = MarshallDeputy(ss);
        commo()->SendInstallSnapshot(partition_id_, site_id, this->term_, this->ss_index_, this->ss_term_, snapshot, term, success);
        Coroutine::Sleep(HEARTBEAT_INTERVAL);
        if (term > term_) {
          this->term_ = term;
          this->is_leader_ = false;
          this->Persist();
        }
        // Log_debug("success: %d", success);
        if (success) {
          this->next_index_[site_id] = this->ss_index_ + 1;
          this->match_index_[site_id] = this->ss_index_;
        }
        return;
      }
      vector<MarshallDeputy> entries = vector<MarshallDeputy>(this->log_.begin()+prevLogIndex-this->ss_index_, this->log_.end());
      // for (int i=prevLogIndex; i<this->log_.size(); i++) {
      //   entries.push_back(this->log_[i]);
      // }
      vector<uint64_t> entry_terms = vector<uint64_t>(this->log_terms_.begin()+prevLogIndex-this->ss_index_, this->log_terms_.end());
      // Log_debug("send an rpc: append entries");
      commo()->SendAppendEntries(partition_id_, site_id, term_, prevLogIndex, prevLogTerm, entries, entry_terms, leaderCommit, term, success);
      Coroutine::Sleep(HEARTBEAT_INTERVAL);
      if (term > term_) {
        this->term_ = term;
        this->is_leader_ = false;
        this->Persist();
        return;
      }
      // Log_debug("success: %d", success);
      if (success) {
        this->next_index_[site_id] = prevLogIndex + entries.size() + 1;
        this->match_index_[site_id] = prevLogIndex + entries.size();
        // Log_info("site %lu next index: %lu, match index: %lu", site_id, this->next_index_[site_id], this->match_index_[site_id]);
      } else {
        this->next_index_[site_id] = max(this->next_index_[site_id]-1, (uint64_t)1);
      }
    });
  }  
  Coroutine::Sleep(HEARTBEAT_INTERVAL);
  // Log_info("count: %d", count);
  for (int N=this->commit_index_+1; N<=this->log_.size()+this->ss_index_; N++) {
    int count = 0;
    for (auto p : proxies) {
      if (p.first == site_id_) {
        continue;
      }
      if (this->match_index_[p.first] >= N) {
        count++;
      }
    }
    if (count >= (proxies.size()-1)/2) {
      this->commit_index_ = N;
      // Log_debug("commit index: %lu", this->commit_index_);
    }
  }

  std::lock_guard<std::recursive_mutex> lock(mtx_);
  if(this->commit_index_>this->last_applied_) {
    auto old_last_applied = this->last_applied_;
    // this->last_applied_ = this->commit_index_;
    // Log_debug("last_applied: %lu", this->last_applied_);
    for (int i=old_last_applied-this->ss_index_; i<this->commit_index_-this->ss_index_; i++) {
      if(this->shutdown_) break;
      // if (this->log_[i].sp_data_->kind_ == MarshallDeputy::CMD_NOOP) continue;
      // Log_debug("apply log %lu", i+this->ss_index_);
      // Log_debug("apply log %lu", this->log_[i].sp_data_->kind_);
      this->last_applied_++;
      this->app_next_(*this->log_[i].sp_data_);
    }
    this->Persist();
  }
}

bool RaftServer::RequestVote() {
  /* Your code here. This function can be called from another OS thread. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  // Log_info("RequestVote");
  uint64_t lastLogIndex = this->log_.size() + this->ss_index_;
  uint64_t lastLogTerm = (!this->log_.empty())?this->log_terms_.back():this->ss_term_;
  uint64_t candidateId = site_id_;
  uint64_t vote_count = 0;

  auto proxies = commo()->rpc_par_proxies_[partition_id_];
  for (int i = 0; i < proxies.size(); i++) {
    auto p = proxies[i];
    if (p.first == candidateId) {
      vote_count++;
      continue;
    }
    uint64_t site_id = p.first;
    Coroutine::CreateRun([this, site_id, lastLogIndex, lastLogTerm, &vote_count](){
      bool_t vote_granted = false;
      bool_t success = false;
      // Log_info("send an rpc: request vote to site %lu", site_id);
      commo()->SendDryRun(partition_id_, site_id, this->term_+1, lastLogIndex, lastLogTerm, vote_granted, success);
      Coroutine::Sleep(HEARTBEAT_INTERVAL);
      if (vote_granted) {
        vote_count++;
      }
    });
  }
  Coroutine::Sleep(HEARTBEAT_INTERVAL);
  // Log_info("vote count: %lu", vote_count);
  if (vote_count < 1 + (proxies.size()-1)/2) {
    return false;
  }

  this->voted_for_ = candidateId;
  this->term_ += 1;
  this->Persist();
  vote_count = 0;
  // Log_info("term: %lu, candidateId: %lu, lastLogIndex: %lu, lastLogTerm: %lu", *this->term_, candidateId, lastLogIndex, lastLogTerm);

  for (int i = 0; i < proxies.size(); i++) {
    auto p = proxies[i];
    if (p.first == candidateId) {
      vote_count++;
      continue;
    }
    uint64_t site_id = p.first;
    Coroutine::CreateRun([this, site_id, candidateId, lastLogIndex, lastLogTerm, &vote_count](){
      bool_t vote_granted = false;
      bool_t success = false;
      // Log_info("send an rpc: request vote to site %lu", site_id);
      commo()->SendRequestVote(partition_id_, site_id, this->term_, candidateId, lastLogIndex, lastLogTerm, vote_granted, success);
      Coroutine::Sleep(3*HEARTBEAT_INTERVAL);
      if (vote_granted) {
        vote_count++;
      }
    });
  }
  Coroutine::Sleep(3*HEARTBEAT_INTERVAL);
  // Log_info("vote count: %lu", vote_count);
  if (vote_count >= 1 + (proxies.size()-1)/2) {
    return true;
  }
  return false;
}

void RaftServer::SyncRpcExample() {
  /* This is an example of synchronous RPC using coroutine; feel free to 
     modify this function to dispatch/receive your own messages. 
     You can refer to the other function examples in commo.h/cc on how 
     to send/recv a Marshallable object over RPC. */
  Coroutine::CreateRun([this](){
    string res;
    auto event = commo()->SendString(0, /* partition id is always 0 for lab1 */
                                     0, "hello", &res);
    event->Wait(1000000); //timeout after 1000000us=1s
    if (event->status_ == Event::TIMEOUT) {
      Log_info("timeout happens");
    } else {
      Log_info("rpc response is: %s", res.c_str()); 
    }
  });
}

/* Do not modify any code below here */

void RaftServer::Disconnect(const bool disconnect) {
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  verify(disconnected_ != disconnect);
  // global map of rpc_par_proxies_ values accessed by partition then by site
  static map<parid_t, map<siteid_t, map<siteid_t, vector<SiteProxyPair>>>> _proxies{};
  if (_proxies.find(partition_id_) == _proxies.end()) {
    _proxies[partition_id_] = {};
  }
  RaftCommo *c = (RaftCommo*) commo();
  if (disconnect) {
    verify(_proxies[partition_id_][loc_id_].size() == 0);
    verify(c->rpc_par_proxies_.size() > 0);
    auto sz = c->rpc_par_proxies_.size();
    _proxies[partition_id_][loc_id_].insert(c->rpc_par_proxies_.begin(), c->rpc_par_proxies_.end());
    c->rpc_par_proxies_ = {};
    verify(_proxies[partition_id_][loc_id_].size() == sz);
    verify(c->rpc_par_proxies_.size() == 0);
  } else {
    verify(_proxies[partition_id_][loc_id_].size() > 0);
    auto sz = _proxies[partition_id_][loc_id_].size();
    c->rpc_par_proxies_ = {};
    c->rpc_par_proxies_.insert(_proxies[partition_id_][loc_id_].begin(), _proxies[partition_id_][loc_id_].end());
    _proxies[partition_id_][loc_id_] = {};
    verify(_proxies[partition_id_][loc_id_].size() == 0);
    verify(c->rpc_par_proxies_.size() == sz);
  }
  disconnected_ = disconnect;
}

bool RaftServer::IsDisconnected() {
  return disconnected_;
}

} // namespace janus
