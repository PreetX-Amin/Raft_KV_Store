#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class CarouselService: public rrr::Service {
public:
    enum {
        CAROUSELREADANDPREPARE = 0x58ce53b0,
        CAROUSELACCEPT = 0x47d18b01,
        CAROUSELFASTACCEPT = 0x29a47e0b,
        CAROUSELDECIDE = 0x6162e796,
    };
    int __reg_to__(rrr::Server* svr) {
        int ret = 0;
        if ((ret = svr->reg(CAROUSELREADANDPREPARE, this, &CarouselService::__CarouselReadAndPrepare__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(CAROUSELACCEPT, this, &CarouselService::__CarouselAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(CAROUSELFASTACCEPT, this, &CarouselService::__CarouselFastAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(CAROUSELDECIDE, this, &CarouselService::__CarouselDecide__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(CAROUSELREADANDPREPARE);
        svr->unreg(CAROUSELACCEPT);
        svr->unreg(CAROUSELFASTACCEPT);
        svr->unreg(CAROUSELDECIDE);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void CarouselReadAndPrepare(const rrr::i64& tid, const MarshallDeputy& cmd, const bool_t& leader, rrr::i32* res, TxnOutput* output, rrr::DeferredReply* defer) = 0;
    virtual void CarouselAccept(const uint64_t& cmd_id, const int64_t& ballot, const int32_t& decision, rrr::DeferredReply* defer) = 0;
    virtual void CarouselFastAccept(const uint64_t& cmd_id, const std::vector<SimpleCommand>& txn_cmds, rrr::i32* res, rrr::DeferredReply* defer) = 0;
    virtual void CarouselDecide(const uint64_t& cmd_id, const rrr::i32& commit, rrr::DeferredReply* defer) = 0;
private:
    void __CarouselReadAndPrepare__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        rrr::i64* in_0 = new rrr::i64;
        req->m >> *in_0;
        MarshallDeputy* in_1 = new MarshallDeputy;
        req->m >> *in_1;
        bool_t* in_2 = new bool_t;
        req->m >> *in_2;
        rrr::i32* out_0 = new rrr::i32;
        TxnOutput* out_1 = new TxnOutput;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->CarouselReadAndPrepare(*in_0, *in_1, *in_2, out_0, out_1, __defer__);
    }
    void __CarouselAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        int64_t* in_1 = new int64_t;
        req->m >> *in_1;
        int32_t* in_2 = new int32_t;
        req->m >> *in_2;
        auto __marshal_reply__ = [=] {
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->CarouselAccept(*in_0, *in_1, *in_2, __defer__);
    }
    void __CarouselFastAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::vector<SimpleCommand>* in_1 = new std::vector<SimpleCommand>;
        req->m >> *in_1;
        rrr::i32* out_0 = new rrr::i32;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->CarouselFastAccept(*in_0, *in_1, out_0, __defer__);
    }
    void __CarouselDecide__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        rrr::i32* in_1 = new rrr::i32;
        req->m >> *in_1;
        auto __marshal_reply__ = [=] {
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->CarouselDecide(*in_0, *in_1, __defer__);
    }
};

class CarouselProxy {
protected:
    rrr::Client* __cl__;
public:
    CarouselProxy(rrr::Client* cl): __cl__(cl) { }
    rrr::Future* async_CarouselReadAndPrepare(const rrr::i64& tid, const MarshallDeputy& cmd, const bool_t& leader, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(CarouselService::CAROUSELREADANDPREPARE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tid;
            *__cl__ << cmd;
            *__cl__ << leader;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 CarouselReadAndPrepare(const rrr::i64& tid, const MarshallDeputy& cmd, const bool_t& leader, rrr::i32* res, TxnOutput* output) {
        rrr::Future* __fu__ = this->async_CarouselReadAndPrepare(tid, cmd, leader);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *output;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_CarouselAccept(const uint64_t& cmd_id, const int64_t& ballot, const int32_t& decision, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(CarouselService::CAROUSELACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd_id;
            *__cl__ << ballot;
            *__cl__ << decision;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 CarouselAccept(const uint64_t& cmd_id, const int64_t& ballot, const int32_t& decision) {
        rrr::Future* __fu__ = this->async_CarouselAccept(cmd_id, ballot, decision);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_CarouselFastAccept(const uint64_t& cmd_id, const std::vector<SimpleCommand>& txn_cmds, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(CarouselService::CAROUSELFASTACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd_id;
            *__cl__ << txn_cmds;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 CarouselFastAccept(const uint64_t& cmd_id, const std::vector<SimpleCommand>& txn_cmds, rrr::i32* res) {
        rrr::Future* __fu__ = this->async_CarouselFastAccept(cmd_id, txn_cmds);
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
    rrr::Future* async_CarouselDecide(const uint64_t& cmd_id, const rrr::i32& commit, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(CarouselService::CAROUSELDECIDE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd_id;
            *__cl__ << commit;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 CarouselDecide(const uint64_t& cmd_id, const rrr::i32& commit) {
        rrr::Future* __fu__ = this->async_CarouselDecide(cmd_id, commit);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        __fu__->release();
        return __ret__;
    }
};

} // namespace janus



