#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class RaftService: public rrr::Service {
public:
    enum {
        REQUESTVOTE = 0x5e8185f5,
        APPENDENTRIES = 0x16cd1809,
        HELLORPC = 0x42592ec9,
        HEARTBEAT = 0x1da37949,
    };
    int __reg_to__(rrr::Server* svr) {
        int ret = 0;
        if ((ret = svr->reg(REQUESTVOTE, this, &RaftService::__RequestVote__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(APPENDENTRIES, this, &RaftService::__AppendEntries__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(HELLORPC, this, &RaftService::__HelloRpc__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(HEARTBEAT, this, &RaftService::__HeartBeat__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(REQUESTVOTE);
        svr->unreg(APPENDENTRIES);
        svr->unreg(HELLORPC);
        svr->unreg(HEARTBEAT);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void RequestVote(const uint64_t& term, const uint64_t& candidateId, const uint64_t& lastLogIndex, const uint64_t& lastLogTerm, bool_t* vote_granted, rrr::DeferredReply* defer) = 0;
    virtual void AppendEntries(const uint64_t& term, const uint64_t& prevLogIndex, const uint64_t& prevLogTerm, const std::vector<MarshallDeputy>& entries, const uint64_t& leaderCommit, uint64_t* svr_term, bool_t* success, rrr::DeferredReply* defer) = 0;
    virtual void HelloRpc(const std::string& req, std::string* res, rrr::DeferredReply* defer) = 0;
    virtual void HeartBeat(bool_t* followerResponseOK, rrr::DeferredReply* defer) = 0;
private:
    void __RequestVote__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        uint64_t* in_1 = new uint64_t;
        req->m >> *in_1;
        uint64_t* in_2 = new uint64_t;
        req->m >> *in_2;
        uint64_t* in_3 = new uint64_t;
        req->m >> *in_3;
        bool_t* out_0 = new bool_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RequestVote(*in_0, *in_1, *in_2, *in_3, out_0, __defer__);
    }
    void __AppendEntries__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        uint64_t* in_1 = new uint64_t;
        req->m >> *in_1;
        uint64_t* in_2 = new uint64_t;
        req->m >> *in_2;
        std::vector<MarshallDeputy>* in_3 = new std::vector<MarshallDeputy>;
        req->m >> *in_3;
        uint64_t* in_4 = new uint64_t;
        req->m >> *in_4;
        uint64_t* out_0 = new uint64_t;
        bool_t* out_1 = new bool_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete in_4;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->AppendEntries(*in_0, *in_1, *in_2, *in_3, *in_4, out_0, out_1, __defer__);
    }
    void __HelloRpc__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::string* in_0 = new std::string;
        req->m >> *in_0;
        std::string* out_0 = new std::string;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->HelloRpc(*in_0, out_0, __defer__);
    }
    void __HeartBeat__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        bool_t* out_0 = new bool_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->HeartBeat(out_0, __defer__);
    }
};

class RaftProxy {
protected:
    rrr::Client* __cl__;
public:
    RaftProxy(rrr::Client* cl): __cl__(cl) { }
    rrr::Future* async_RequestVote(const uint64_t& term, const uint64_t& candidateId, const uint64_t& lastLogIndex, const uint64_t& lastLogTerm, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RaftService::REQUESTVOTE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << term;
            *__cl__ << candidateId;
            *__cl__ << lastLogIndex;
            *__cl__ << lastLogTerm;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RequestVote(const uint64_t& term, const uint64_t& candidateId, const uint64_t& lastLogIndex, const uint64_t& lastLogTerm, bool_t* vote_granted) {
        rrr::Future* __fu__ = this->async_RequestVote(term, candidateId, lastLogIndex, lastLogTerm);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *vote_granted;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_AppendEntries(const uint64_t& term, const uint64_t& prevLogIndex, const uint64_t& prevLogTerm, const std::vector<MarshallDeputy>& entries, const uint64_t& leaderCommit, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RaftService::APPENDENTRIES, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << term;
            *__cl__ << prevLogIndex;
            *__cl__ << prevLogTerm;
            *__cl__ << entries;
            *__cl__ << leaderCommit;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 AppendEntries(const uint64_t& term, const uint64_t& prevLogIndex, const uint64_t& prevLogTerm, const std::vector<MarshallDeputy>& entries, const uint64_t& leaderCommit, uint64_t* svr_term, bool_t* success) {
        rrr::Future* __fu__ = this->async_AppendEntries(term, prevLogIndex, prevLogTerm, entries, leaderCommit);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *svr_term;
            __fu__->get_reply() >> *success;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_HelloRpc(const std::string& req, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RaftService::HELLORPC, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << req;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 HelloRpc(const std::string& req, std::string* res) {
        rrr::Future* __fu__ = this->async_HelloRpc(req);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_HeartBeat(const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RaftService::HEARTBEAT, __fu_attr__);
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 HeartBeat(bool_t* followerResponseOK) {
        rrr::Future* __fu__ = this->async_HeartBeat();
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *followerResponseOK;
        }
        __fu__->release();
        return __ret__;
    }
};

} // namespace janus



