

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

Marshal& RaftServerStateMarshallable::ToMarshal(Marshal& m) const {
  m << this->term_;
  m << this->voted_for_;
  m << this->last_applied_;
  m << this->log_terms_;
  m << this->log_;
  
  return m;
}

Marshal& RaftServerStateMarshallable::FromMarshal(Marshal& m) {
  m >> this->term_;
  m >> this->voted_for_;
  m >> this->last_applied_;
  m >> this->log_terms_;
  m >> this->log_;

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
  // std::lock_guard<std::recursive_mutex> lock(mtx_);
  // delete term_;
  // delete voted_for_;
  // for (auto p : this->log_) {
  //   delete p;
  // }
}

void RaftServer::Setup() {
  /* Your code here for server setup. Due to the asynchronous nature of the 
     framework, this function could be called after a RPC handler is triggered. 
     Your code should be aware of that. This function is always called in the 
     same OS thread as the RPC handlers. */
  // SyncRpcExample();
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  // Log_info("RaftServer::RaftServer()");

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
      /*Start election only if not recieved any message from leader*/
      if (!this->recieved_rcp_ && !this->shutdown_) {
        // if(this->loc_id_!=0) continue;
        // Log_info("%d start election", this->loc_id_);
        if(this->RequestVote()) {
          this->is_leader_ = true;
          this->next_index_.clear();
          this->match_index_.clear();
          for (auto p : this->commo()->rpc_par_proxies_[0]) {
            if (p.first == this->loc_id_) {
              continue;
            }
            this->next_index_[p.first] = this->log_.size()+1;
            this->match_index_[p.first] = 0;
          }
          // Log_info("%d become leader", this->loc_id_);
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
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  this->shutdown_ = true;
  this->Persist();
  Coroutine::Sleep(30*HEARTBEAT_INTERVAL);
}

void RaftServer::Persist() {
  /* Your code here for persisting raft state */
  auto cmd = std::make_shared<RaftServerStateMarshallable>();
  cmd->term_ = this->term_;
  cmd->voted_for_ = this->voted_for_;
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
  this->log_ = cmd_ptr->log_;
  this->last_applied_ = cmd_ptr->last_applied_;
  this->commit_index_ = this->last_applied_;
  this->log_terms_ = cmd_ptr->log_terms_;
  // this->log_indexes_ = cmd_ptr->log_indexes_;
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
  // this->Persist();
  *index = log_.size();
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
  auto proxies = commo()->rpc_par_proxies_[0];
  for (auto p : proxies) {
    if (p.first == loc_id_) {
      continue;
    }

    Coroutine::CreateRun([this, p](){
      uint64_t prevLogIndex = this->next_index_[p.first] - 1;
      uint64_t prevLogTerm = (prevLogIndex)?(this->log_terms_)[prevLogIndex-1]:0;
      
      uint64_t leaderCommit = this->commit_index_;
      uint64_t term = this->term_;
      bool_t success = false;
      if (prevLogIndex == this->log_.size()) {
        commo()->SendAppendEntries(0, p.first, term_, prevLogIndex, prevLogTerm, vector<MarshallDeputy>(), vector<uint64_t>(), leaderCommit, term, success);
        Coroutine::Sleep(HEARTBEAT_INTERVAL);
        if (term > term_) {
          this->term_ = term;
          this->is_leader_ = false;
          // this->Persist();
        }
        return;
      }
      vector<MarshallDeputy> entries = vector<MarshallDeputy>(this->log_.begin()+prevLogIndex, this->log_.end());
      // for (int i=prevLogIndex; i<this->log_.size(); i++) {
      //   entries.push_back(this->log_[i]);
      // }
      vector<uint64_t> entry_terms = vector<uint64_t>(this->log_terms_.begin()+prevLogIndex, this->log_terms_.end());
      // Log_info("send an rpc: append entries");
      commo()->SendAppendEntries(0, p.first, term_, prevLogIndex, prevLogTerm, entries, entry_terms, leaderCommit, term, success);
      Coroutine::Sleep(HEARTBEAT_INTERVAL);
      if (term > term_) {
        this->term_ = term;
        this->is_leader_ = false;
        // this->Persist();
        return;
      }
      if (success) {
        this->next_index_[p.first] = prevLogIndex + entries.size() + 1;
        this->match_index_[p.first] = prevLogIndex + entries.size();
        // Log_info("site %lu next index: %lu, match index: %lu", p.first, this->next_index_[p.first], this->match_index_[p.first]);
      } else {
        this->next_index_[p.first] = max(this->next_index_[p.first]-1, (uint64_t)1);
      }
    });
  }  
  Coroutine::Sleep(HEARTBEAT_INTERVAL);
  // Log_info("count: %d", count);
  for (int N=this->commit_index_+1; N<=this->log_.size(); N++) {
    int count = 0;
    for (auto p : proxies) {
      if (p.first == loc_id_) {
        continue;
      }
      if (this->match_index_[p.first] >= N) {
        count++;
      }
    }
    if (count >= (proxies.size()-1)/2) {
      this->commit_index_ = N;
      // Log_info("commit index: %lu", this->commit_index_);
    }
  }

  if(this->commit_index_>this->last_applied_) {
    auto old_last_applied = this->last_applied_;
    this->last_applied_ = this->commit_index_;
    Log_debug("last_applied: %lu", this->last_applied_);
    for (int i=old_last_applied; i<this->last_applied_; i++) {
      if(this->shutdown_) break;
      this->app_next_(*this->log_[i].sp_data_);
    }
  }
}

bool RaftServer::RequestVote() {
  /* Your code here. This function can be called from another OS thread. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  // Log_info("RequestVote");
  uint64_t lastLogIndex = this->log_.size();
  uint64_t lastLogTerm = (lastLogIndex)?this->log_terms_[lastLogIndex-1]:0;
  uint64_t candidateId = loc_id_;
  this->voted_for_ = candidateId;
  this->term_ += 1;
  // this->Persist();
  uint64_t vote_count = 0;
  auto proxies = commo()->rpc_par_proxies_[0];
  // Log_info("term: %lu, candidateId: %lu, lastLogIndex: %lu, lastLogTerm: %lu", *this->term_, candidateId, lastLogIndex, lastLogTerm);

  for (int i = 0; i < proxies.size(); i++) {
    auto p = proxies[i];
    if (p.first == candidateId) {
      vote_count++;
      continue;
    }
    Coroutine::CreateRun([this, p, candidateId, lastLogIndex, lastLogTerm, &vote_count](){
      bool_t vote_granted = false;
      bool_t success = false;
      // Log_info("send an rpc: request vote to site %lu", p.first);
      for (int i=0; i<2; i++) {
        commo()->SendRequestVote(0, p.first, this->term_, candidateId, lastLogIndex, lastLogTerm, vote_granted, success);
        Coroutine::Sleep(5*HEARTBEAT_INTERVAL);
        if(success) break;
      }
      if (vote_granted) {
        vote_count++;
      }
    });
  }
  Coroutine::Sleep(10*HEARTBEAT_INTERVAL);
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
