

#include "server.h"
// #include "paxos_worker.h"
#include "exec.h"
#include "frame.h"
#include "coordinator.h"
#include "../classic/tpc_command.h"


namespace janus {

RaftServer::RaftServer(Frame * frame, shared_ptr<Persister> persister_) {
  frame_ = frame ;
  persister = persister_;
  /* Your code here for server initialization. Note that this function is 
     called in a different OS thread. Be careful about thread safety if 
     you want to initialize variables here. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  
  /* Persistant State */
  term_ = new uint64_t(0);
  voted_for_ = new uint64_t(0);
  *voted_for_ = (uint64_t)NULL;
  log_ = new vector<LogEntries>();
  LogEntries new_entry;
  new_entry.term = 0;
  new_entry.index = 0;
  new_entry.cmd = NULL;
  log_->push_back(new_entry);

  /* Volatile State */
  commit_index_ = 0;
  last_applied_ = 0;

  /* Volatile State on Leaders */
  next_index_ = vector<pair<locid_t, uint64_t>>();
  match_index_ = vector<pair<locid_t, uint64_t>>();

  /*Election variables*/
  recieved_rcp_ = false;
  is_leader_ = false;
}

RaftServer::~RaftServer() {
  /* Your code here for server teardown */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  delete term_;
  delete voted_for_;
  delete[] log_;
}

void RaftServer::Setup() {
  /* Your code here for server setup. Due to the asynchronous nature of the 
     framework, this function could be called after a RPC handler is triggered. 
     Your code should be aware of that. This function is always called in the 
     same OS thread as the RPC handlers. */
  // SyncRpcExample();
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  int timeout = (rand() % 10)*HEARTBEAT_INTERVAL + 10*HEARTBEAT_INTERVAL;
  // Log_info("RaftServer::RaftServer()");

  Coroutine::CreateRun([this, timeout](){
    /*Emplement election timeout*/
    while(true) {
      if (is_leader_) {
        auto proxies = commo()->rpc_par_proxies_[0];
        for (auto p : proxies) {
          if (p.first == loc_id_) {
            continue;
          }
          // auto cmd = make_shared<Marshallable>();
          commo()->SendAppendEntries(0, p.first, nullptr);
        }
        Coroutine::Sleep(HEARTBEAT_INTERVAL);
        continue;
      }
      /*Election timeout*/
      Coroutine::Sleep(timeout);
      /*Start election only if not recieved any message from leader*/
      if (!this->recieved_rcp_) {
        // if(this->loc_id_!=0) continue;
        Log_info("%d start election", this->loc_id_);
        if(this->RequestVote()) {
          is_leader_ = true;
          Log_info("become leader");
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
}

void RaftServer::Persist() {
  /* Your code here for persisting raft state */
}

void RaftServer::ReadPersist() {
  /* Your code here for reading persisted raft state */
}

bool RaftServer::Start(shared_ptr<Marshallable> &cmd,
                       uint64_t *index,
                       uint64_t *term) {
  /* Your code here. This function can be called from another OS thread. */
  if (!is_leader_) {
    return false;
  }
  LogEntries new_entry;
  new_entry.term = *term_;
  new_entry.index = log_->size();
  new_entry.cmd = cmd;
  log_->push_back(new_entry);
  *index = new_entry.index;
  *term = new_entry.term;

  return true;
}

void RaftServer::GetState(bool *is_leader, uint64_t *term) {
  /* Your code here. This function can be called from another OS thread. */
  *is_leader = is_leader_;
  *term = *term_;
  return;
}

// void RaftServer::AppendEntries() {
  
// }

bool RaftServer::RequestVote() {
  /* Your code here. This function can be called from another OS thread. */
  std::lock_guard<std::recursive_mutex> lock(mtx_);
  uint64_t lastLogIndex = log_->back().index;
  uint64_t lastLogTerm = log_->back().term;
  uint64_t candidateId = loc_id_;
  *voted_for_ = candidateId;
  *term_ = *term_ + 1;
  uint64_t vote_count = 0;
  auto proxies = commo()->rpc_par_proxies_[0];

  for (int i = 0; i < proxies.size(); i++) {
    auto p = proxies[i];
    if (p.first == candidateId) {
      vote_count++;
      continue;
    }
    Coroutine::CreateRun([this, p, candidateId, lastLogIndex, lastLogTerm, &vote_count](){
      bool_t vote_granted = false;
      bool_t success = false;
      for (int i=0; i<3; i++) {
        commo()->SendRequestVote(0, p.first, *term_, candidateId, lastLogIndex, lastLogTerm, vote_granted, success);
        Coroutine::Sleep(3*HEARTBEAT_INTERVAL);
        if(success) break;
      }
      if (vote_granted) {
        vote_count++;
      }
    });
  }
  Coroutine::Sleep(10*HEARTBEAT_INTERVAL);
  Log_info("vote count: %lu", vote_count);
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
