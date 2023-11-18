#include "../deptran/__dep__.h"
#include "server.h"
#include "../deptran/raft/server.h"
#include "client.h"

namespace janus {

static int volatile x1 =
    MarshallDeputy::RegInitializer(MarshallDeputy::CMD_MULTI_STRING,
                                     [] () -> Marshallable* {
                                       return new MultiStringMarshallable;
                                     });

Marshal& MultiStringMarshallable::ToMarshal(Marshal& m) const {
  int32_t sz = data_.size();
  m << sz;
  for (auto& str : data_) {
    m << str;
  }
  return m;
}

Marshal& MultiStringMarshallable::FromMarshal(Marshal& m) {
  int32_t sz;
  m >> sz;
  data_.resize(sz, "");
  for (auto& str : data_) {
    string s;
    m >> s;
    // Log_debug(s.c_str());
    str = s;
  }
  return m;
}

KvServer::KvServer(uint64_t maxraftstate=0) {
    maxraftstate_ = maxraftstate;
    Log_debug("maxraftstate: %lu", maxraftstate_);
}

KvServer::~KvServer() {
  /* Your code here for server teardown */

}

int64_t KvServer::GetNextOpId() {
  verify(sp_log_svr_);
  int64_t ret = sp_log_svr_->site_id_;
  ret = ret << 32;
  ret = ret + op_id_cnt_++; 
  return ret;
}

void KvServer::SaveSnapShot() {
  /* Your code here for snapshot */
  std::lock_guard<std::recursive_mutex> lock(GetRaftServer().mtx_);
  Log_debug("maxraftstate: %lu, raft state size: %lu", this->maxraftstate_, GetRaftServer().persister->RaftStateSize());
  vector<string> keys{};
  vector<string> values{};

  for (auto& kv : this->kv_map_) {
    keys.push_back(kv.first);
    values.push_back(kv.second);
  }
  vector<uint64_t> op_id_vec(op_id_vec_.begin(), op_id_vec_.end());
  uint64_t last_applied = GetRaftServer().last_applied_;
  GetRaftServer().SaveStateAndSnapshot(keys, values, op_id_vec, last_applied);
  Log_debug("Done saving snapshot");
}

int KvServer::Put(const uint64_t& oid, 
                  const string& k,
                  const string& v) {
  /* your code here */

  bool is_leader;
  uint64_t term, index;

  auto cmd = std::make_shared<MultiStringMarshallable>();
  cmd->data_.push_back(to_string(oid));
  cmd->data_.push_back("put");
  cmd->data_.push_back(k);
  cmd->data_.push_back(v);

  auto cmd_ptr = dynamic_pointer_cast<Marshallable>(cmd);

  is_leader = GetRaftServer().Start(cmd_ptr, &index, &term);

  if (!is_leader) {
    return KV_NOTLEADER;
  }

  auto ev = Reactor::CreateSpEvent<IntEvent>();
  op_id_event_map_[oid] = ev;
  ev->Wait(20*100000);
  // Coroutine::Sleep(10*100000);
  // Log_info("wait for %u", ev->status_ == Event::TIMEOUT);

  if (ev->status_ == Event::TIMEOUT && std::find(op_id_vec_.begin(), op_id_vec_.end(), oid) == op_id_vec_.end()) {
    op_id_event_map_.erase(oid);
    return KV_TIMEOUT;
  }

  // Log_debug("put %s %s", k.c_str(), v.c_str());
  op_id_event_map_.erase(oid);
  op_id_vec_.clear();
  return KV_SUCCESS;
}

int KvServer::Append(const uint64_t& oid, 
                     const string& k,
                     const string& v) {
  /* your code here */
  bool is_leader;
  uint64_t term, index;

  auto cmd = std::make_shared<MultiStringMarshallable>();
  cmd->data_.push_back(to_string(oid));
  cmd->data_.push_back("append");
  cmd->data_.push_back(k);
  cmd->data_.push_back(v);

  auto cmd_ptr = dynamic_pointer_cast<Marshallable>(cmd);

  is_leader = GetRaftServer().Start(cmd_ptr, &index, &term);

  if (!is_leader) {
    return KV_NOTLEADER;
  }
  // Log_debug("Start append %s %s", k.c_str(), v.c_str());

  auto ev = Reactor::CreateSpEvent<IntEvent>();
  op_id_event_map_[oid] = ev;
  ev->Wait(20*100000);

  if (ev->status_ == Event::TIMEOUT && std::find(op_id_vec_.begin(), op_id_vec_.end(), oid) == op_id_vec_.end()) {
    op_id_event_map_.erase(oid);
    return KV_TIMEOUT;
  }

  // Log_debug("append %s %s", k.c_str(), v.c_str());
  op_id_event_map_.erase(oid);
  op_id_vec_.clear();
  return KV_SUCCESS;
}

int KvServer::Get(const uint64_t& oid, 
                  const string& k,
                  string* v) {
  /* your code here */
  bool is_leader;
  uint64_t term, index;

  auto cmd = std::make_shared<MultiStringMarshallable>();
  cmd->data_.push_back(to_string(oid));
  cmd->data_.push_back("get");
  cmd->data_.push_back(k);

  auto cmd_ptr = dynamic_pointer_cast<Marshallable>(cmd);

  is_leader = GetRaftServer().Start(cmd_ptr, &index, &term);

  if (!is_leader) {
    return KV_NOTLEADER;
  }

  auto ev = Reactor::CreateSpEvent<IntEvent>();
  op_id_event_map_[oid] = ev;
  ev->Wait(20*100000);

  if (ev->status_ == Event::TIMEOUT && std::find(op_id_vec_.begin(), op_id_vec_.end(), oid) == op_id_vec_.end()) {
    op_id_event_map_.erase(oid);
    return KV_TIMEOUT;
  }

  op_id_event_map_.erase(oid);
  op_id_vec_.clear();
  if (kv_map_.find(k) != kv_map_.end()) {
    *v = kv_map_[k];
  } else {
    *v = "";
  }
  // Log_debug("get %s: %s", k.c_str(), v->c_str());
  return KV_SUCCESS;
}

void KvServer::OnNextCommand(Marshallable& m) {
  /* your code here */
  if (m.kind_ == MarshallDeputy::CMD_SNAPSHOT) {
    auto v = (RaftSnapShotMarshallable*)(&m);
    Log_debug("on next snapshot %lu %lu", v->ss_term_, v->ss_index_);
    kv_map_.clear();
    // op_id_event_map_.clear();
    op_id_vec_.clear();
    op_id_vec_ = v->oid_vec;
    for (int i=0; i<v->keys.size(); i++) {
      kv_map_[v->keys[i]] = v->values[i];
    }
    return;
  }
  auto v = (MultiStringMarshallable*)(&m);
  // Log_info("on next command %s", v->data_[1].c_str());
  if (v->data_[1] == "put") {
    // Log_debug("put %s %s", v->data_[2].c_str(), v->data_[3].c_str());
    kv_map_[v->data_[2]]=v->data_[3];
  } else if (v->data_[1] == "append") {
    // Log_debug("append %s %s", v->data_[2].c_str(), v->data_[3].c_str());
    if (kv_map_.find(v->data_[2]) == kv_map_.end()) {
      kv_map_[v->data_[2]] = "";
    }
    kv_map_[v->data_[2]]+=v->data_[3];
  } else if (v->data_[1] == "get") {
    // Log_debug("get %s %s", v->data_[2].c_str(), kv_map_[v->data_[2]].c_str());
    // do nothing
  } else {
    verify(0);
  }
  uint64_t oid = stoull(v->data_[0]);
  if(op_id_event_map_.find(oid) != op_id_event_map_.end()){
    op_id_event_map_[oid]->Set(1);
  }
  op_id_vec_.push_back(oid);

  // Log_debug("maxraftstate: %lu", maxraftstate_);
  if (GetRaftServer().persister->RaftStateSize() > this->maxraftstate_) {
    this->SaveSnapShot();
  }
}

shared_ptr<KvClient> KvServer::CreateClient() {
  /* don't change this function */
  auto cli = make_shared<KvClient>();
  cli->commo_ = sp_log_svr_->commo_;
  verify(cli->commo_ != nullptr);
  uint32_t id = sp_log_svr_->site_id_;
  id = id << 16;
  cli->cli_id_ = id+cli_cnt_++; 
  return cli;
}

} // namespace janus;