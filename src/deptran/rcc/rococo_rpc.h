#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class RococoService: public rrr::Service {
public:
    enum {
        RCCDISPATCH = 0x4810df30,
        RCCFINISH = 0x6dedcec3,
        RCCINQUIRE = 0x2feff376,
        RCCDISPATCHRO = 0x51da86d8,
        RCCINQUIREVALIDATION = 0x1ce98531,
        RCCNOTIFYGLOBALVALIDATION = 0x6a029b45,
        JANUSDISPATCH = 0x60ed6a10,
        RCCCOMMIT = 0x173720c6,
        JANUSCOMMIT = 0x42922a59,
        JANUSCOMMITWOGRAPH = 0x10e15880,
        JANUSINQUIRE = 0x35d80bcc,
        RCCPREACCEPT = 0x18ecfcda,
        JANUSPREACCEPT = 0x320524c4,
        JANUSPREACCEPTWOGRAPH = 0x609d6a50,
        RCCACCEPT = 0x36699bb2,
        JANUSACCEPT = 0x452d83a7,
        PREACCEPTFEBRUUS = 0x6611c75a,
        ACCEPTFEBRUUS = 0x1867d24b,
        COMMITFEBRUUS = 0x185845f2,
    };
    int __reg_to__(rrr::Server* svr) {
        int ret = 0;
        if ((ret = svr->reg(RCCDISPATCH, this, &RococoService::__RccDispatch__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCFINISH, this, &RococoService::__RccFinish__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCINQUIRE, this, &RococoService::__RccInquire__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCDISPATCHRO, this, &RococoService::__RccDispatchRo__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCINQUIREVALIDATION, this, &RococoService::__RccInquireValidation__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCNOTIFYGLOBALVALIDATION, this, &RococoService::__RccNotifyGlobalValidation__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSDISPATCH, this, &RococoService::__JanusDispatch__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCCOMMIT, this, &RococoService::__RccCommit__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSCOMMIT, this, &RococoService::__JanusCommit__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSCOMMITWOGRAPH, this, &RococoService::__JanusCommitWoGraph__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSINQUIRE, this, &RococoService::__JanusInquire__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCPREACCEPT, this, &RococoService::__RccPreAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSPREACCEPT, this, &RococoService::__JanusPreAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSPREACCEPTWOGRAPH, this, &RococoService::__JanusPreAcceptWoGraph__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(RCCACCEPT, this, &RococoService::__RccAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(JANUSACCEPT, this, &RococoService::__JanusAccept__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(PREACCEPTFEBRUUS, this, &RococoService::__PreAcceptFebruus__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(ACCEPTFEBRUUS, this, &RococoService::__AcceptFebruus__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(COMMITFEBRUUS, this, &RococoService::__CommitFebruus__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(RCCDISPATCH);
        svr->unreg(RCCFINISH);
        svr->unreg(RCCINQUIRE);
        svr->unreg(RCCDISPATCHRO);
        svr->unreg(RCCINQUIREVALIDATION);
        svr->unreg(RCCNOTIFYGLOBALVALIDATION);
        svr->unreg(JANUSDISPATCH);
        svr->unreg(RCCCOMMIT);
        svr->unreg(JANUSCOMMIT);
        svr->unreg(JANUSCOMMITWOGRAPH);
        svr->unreg(JANUSINQUIRE);
        svr->unreg(RCCPREACCEPT);
        svr->unreg(JANUSPREACCEPT);
        svr->unreg(JANUSPREACCEPTWOGRAPH);
        svr->unreg(RCCACCEPT);
        svr->unreg(JANUSACCEPT);
        svr->unreg(PREACCEPTFEBRUUS);
        svr->unreg(ACCEPTFEBRUUS);
        svr->unreg(COMMITFEBRUUS);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void RccDispatch(const std::vector<SimpleCommand>& cmd, rrr::i32* res, TxnOutput* output, MarshallDeputy* md_graph, rrr::DeferredReply* defer) = 0;
    virtual void RccFinish(const cmdid_t& id, const MarshallDeputy& md_graph, std::map<uint32_t, std::map<int32_t, Value>>* outputs, rrr::DeferredReply* defer) = 0;
    virtual void RccInquire(const txnid_t& txn_id, const int32_t& rank, std::map<uint64_t, parent_set_t>*, rrr::DeferredReply* defer) = 0;
    virtual void RccDispatchRo(const SimpleCommand& cmd, std::map<rrr::i32, Value>* output, rrr::DeferredReply* defer) = 0;
    virtual void RccInquireValidation(const txid_t& tx_id, const int32_t& rank, int32_t* res, rrr::DeferredReply* defer) = 0;
    virtual void RccNotifyGlobalValidation(const txid_t& tx_id, const int32_t& rank, const int32_t& res, rrr::DeferredReply* defer) = 0;
    virtual void JanusDispatch(const std::vector<SimpleCommand>& cmd, rrr::i32* res, TxnOutput* output, MarshallDeputy* ret_graph, rrr::DeferredReply* defer) = 0;
    virtual void RccCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const parent_set_t& parents, int32_t* res, TxnOutput* output, rrr::DeferredReply* defer) = 0;
    virtual void JanusCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const MarshallDeputy& graph, int32_t* res, TxnOutput* output, rrr::DeferredReply* defer) = 0;
    virtual void JanusCommitWoGraph(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, int32_t* res, TxnOutput* output, rrr::DeferredReply* defer) = 0;
    virtual void JanusInquire(const epoch_t& epoch, const txnid_t& txn_id, MarshallDeputy* ret_graph, rrr::DeferredReply* defer) = 0;
    virtual void RccPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, rrr::i32* res, parent_set_t* x, rrr::DeferredReply* defer) = 0;
    virtual void JanusPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, const MarshallDeputy& graph, rrr::i32* res, MarshallDeputy* ret_graph, rrr::DeferredReply* defer) = 0;
    virtual void JanusPreAcceptWoGraph(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, rrr::i32* res, MarshallDeputy* ret_graph, rrr::DeferredReply* defer) = 0;
    virtual void RccAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const parent_set_t& p, rrr::i32* res, rrr::DeferredReply* defer) = 0;
    virtual void JanusAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const MarshallDeputy& graph, rrr::i32* res, rrr::DeferredReply* defer) = 0;
    virtual void PreAcceptFebruus(const txid_t& tx_id, rrr::i32* ret, uint64_t* timestamp, rrr::DeferredReply* defer) = 0;
    virtual void AcceptFebruus(const txid_t& tx_id, const ballot_t& ballot, const uint64_t& timestamp, rrr::i32* ret, rrr::DeferredReply* defer) = 0;
    virtual void CommitFebruus(const txid_t& tx_id, const uint64_t& timestamp, rrr::i32* ret, rrr::DeferredReply* defer) = 0;
private:
    void __RccDispatch__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::vector<SimpleCommand>* in_0 = new std::vector<SimpleCommand>;
        req->m >> *in_0;
        rrr::i32* out_0 = new rrr::i32;
        TxnOutput* out_1 = new TxnOutput;
        MarshallDeputy* out_2 = new MarshallDeputy;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
            *sconn << *out_2;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
            delete out_1;
            delete out_2;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccDispatch(*in_0, out_0, out_1, out_2, __defer__);
    }
    void __RccFinish__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        MarshallDeputy* in_1 = new MarshallDeputy;
        req->m >> *in_1;
        std::map<uint32_t, std::map<int32_t, Value>>* out_0 = new std::map<uint32_t, std::map<int32_t, Value>>;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccFinish(*in_0, *in_1, out_0, __defer__);
    }
    void __RccInquire__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txnid_t* in_0 = new txnid_t;
        req->m >> *in_0;
        int32_t* in_1 = new int32_t;
        req->m >> *in_1;
        std::map<uint64_t, parent_set_t>* out_0 = new std::map<uint64_t, parent_set_t>;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccInquire(*in_0, *in_1, out_0, __defer__);
    }
    void __RccDispatchRo__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        SimpleCommand* in_0 = new SimpleCommand;
        req->m >> *in_0;
        std::map<rrr::i32, Value>* out_0 = new std::map<rrr::i32, Value>;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccDispatchRo(*in_0, out_0, __defer__);
    }
    void __RccInquireValidation__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txid_t* in_0 = new txid_t;
        req->m >> *in_0;
        int32_t* in_1 = new int32_t;
        req->m >> *in_1;
        int32_t* out_0 = new int32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccInquireValidation(*in_0, *in_1, out_0, __defer__);
    }
    void __RccNotifyGlobalValidation__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txid_t* in_0 = new txid_t;
        req->m >> *in_0;
        int32_t* in_1 = new int32_t;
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
        this->RccNotifyGlobalValidation(*in_0, *in_1, *in_2, __defer__);
    }
    void __JanusDispatch__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::vector<SimpleCommand>* in_0 = new std::vector<SimpleCommand>;
        req->m >> *in_0;
        rrr::i32* out_0 = new rrr::i32;
        TxnOutput* out_1 = new TxnOutput;
        MarshallDeputy* out_2 = new MarshallDeputy;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
            *sconn << *out_2;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
            delete out_1;
            delete out_2;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->JanusDispatch(*in_0, out_0, out_1, out_2, __defer__);
    }
    void __RccCommit__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        int32_t* in_2 = new int32_t;
        req->m >> *in_2;
        parent_set_t* in_3 = new parent_set_t;
        req->m >> *in_3;
        int32_t* out_0 = new int32_t;
        TxnOutput* out_1 = new TxnOutput;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->RccCommit(*in_0, *in_1, *in_2, *in_3, out_0, out_1, __defer__);
    }
    void __JanusCommit__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        int32_t* in_2 = new int32_t;
        req->m >> *in_2;
        MarshallDeputy* in_3 = new MarshallDeputy;
        req->m >> *in_3;
        int32_t* out_0 = new int32_t;
        TxnOutput* out_1 = new TxnOutput;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->JanusCommit(*in_0, *in_1, *in_2, *in_3, out_0, out_1, __defer__);
    }
    void __JanusCommitWoGraph__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        int32_t* in_2 = new int32_t;
        req->m >> *in_2;
        int32_t* out_0 = new int32_t;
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
        this->JanusCommitWoGraph(*in_0, *in_1, *in_2, out_0, out_1, __defer__);
    }
    void __JanusInquire__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        epoch_t* in_0 = new epoch_t;
        req->m >> *in_0;
        txnid_t* in_1 = new txnid_t;
        req->m >> *in_1;
        MarshallDeputy* out_0 = new MarshallDeputy;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->JanusInquire(*in_0, *in_1, out_0, __defer__);
    }
    void __RccPreAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        std::vector<SimpleCommand>* in_2 = new std::vector<SimpleCommand>;
        req->m >> *in_2;
        rrr::i32* out_0 = new rrr::i32;
        parent_set_t* out_1 = new parent_set_t;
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
        this->RccPreAccept(*in_0, *in_1, *in_2, out_0, out_1, __defer__);
    }
    void __JanusPreAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        std::vector<SimpleCommand>* in_2 = new std::vector<SimpleCommand>;
        req->m >> *in_2;
        MarshallDeputy* in_3 = new MarshallDeputy;
        req->m >> *in_3;
        rrr::i32* out_0 = new rrr::i32;
        MarshallDeputy* out_1 = new MarshallDeputy;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->JanusPreAccept(*in_0, *in_1, *in_2, *in_3, out_0, out_1, __defer__);
    }
    void __JanusPreAcceptWoGraph__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rank_t* in_1 = new rank_t;
        req->m >> *in_1;
        std::vector<SimpleCommand>* in_2 = new std::vector<SimpleCommand>;
        req->m >> *in_2;
        rrr::i32* out_0 = new rrr::i32;
        MarshallDeputy* out_1 = new MarshallDeputy;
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
        this->JanusPreAcceptWoGraph(*in_0, *in_1, *in_2, out_0, out_1, __defer__);
    }
    void __RccAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rrr::i32* in_1 = new rrr::i32;
        req->m >> *in_1;
        ballot_t* in_2 = new ballot_t;
        req->m >> *in_2;
        parent_set_t* in_3 = new parent_set_t;
        req->m >> *in_3;
        rrr::i32* out_0 = new rrr::i32;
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
        this->RccAccept(*in_0, *in_1, *in_2, *in_3, out_0, __defer__);
    }
    void __JanusAccept__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        cmdid_t* in_0 = new cmdid_t;
        req->m >> *in_0;
        rrr::i32* in_1 = new rrr::i32;
        req->m >> *in_1;
        ballot_t* in_2 = new ballot_t;
        req->m >> *in_2;
        MarshallDeputy* in_3 = new MarshallDeputy;
        req->m >> *in_3;
        rrr::i32* out_0 = new rrr::i32;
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
        this->JanusAccept(*in_0, *in_1, *in_2, *in_3, out_0, __defer__);
    }
    void __PreAcceptFebruus__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txid_t* in_0 = new txid_t;
        req->m >> *in_0;
        rrr::i32* out_0 = new rrr::i32;
        uint64_t* out_1 = new uint64_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->PreAcceptFebruus(*in_0, out_0, out_1, __defer__);
    }
    void __AcceptFebruus__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txid_t* in_0 = new txid_t;
        req->m >> *in_0;
        ballot_t* in_1 = new ballot_t;
        req->m >> *in_1;
        uint64_t* in_2 = new uint64_t;
        req->m >> *in_2;
        rrr::i32* out_0 = new rrr::i32;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->AcceptFebruus(*in_0, *in_1, *in_2, out_0, __defer__);
    }
    void __CommitFebruus__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        txid_t* in_0 = new txid_t;
        req->m >> *in_0;
        uint64_t* in_1 = new uint64_t;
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
        this->CommitFebruus(*in_0, *in_1, out_0, __defer__);
    }
};

class RococoProxy {
protected:
    rrr::Client* __cl__;
public:
    RococoProxy(rrr::Client* cl): __cl__(cl) { }
    rrr::Future* async_RccDispatch(const std::vector<SimpleCommand>& cmd, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCDISPATCH, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccDispatch(const std::vector<SimpleCommand>& cmd, rrr::i32* res, TxnOutput* output, MarshallDeputy* md_graph) {
        rrr::Future* __fu__ = this->async_RccDispatch(cmd);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *output;
            __fu__->get_reply() >> *md_graph;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccFinish(const cmdid_t& id, const MarshallDeputy& md_graph, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCFINISH, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << id;
            *__cl__ << md_graph;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccFinish(const cmdid_t& id, const MarshallDeputy& md_graph, std::map<uint32_t, std::map<int32_t, Value>>* outputs) {
        rrr::Future* __fu__ = this->async_RccFinish(id, md_graph);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *outputs;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccInquire(const txnid_t& txn_id, const int32_t& rank, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCINQUIRE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccInquire(const txnid_t& txn_id, const int32_t& rank, std::map<uint64_t, parent_set_t>* out_0) {
        rrr::Future* __fu__ = this->async_RccInquire(txn_id, rank);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *out_0;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccDispatchRo(const SimpleCommand& cmd, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCDISPATCHRO, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccDispatchRo(const SimpleCommand& cmd, std::map<rrr::i32, Value>* output) {
        rrr::Future* __fu__ = this->async_RccDispatchRo(cmd);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *output;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccInquireValidation(const txid_t& tx_id, const int32_t& rank, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCINQUIREVALIDATION, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << rank;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccInquireValidation(const txid_t& tx_id, const int32_t& rank, int32_t* res) {
        rrr::Future* __fu__ = this->async_RccInquireValidation(tx_id, rank);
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
    rrr::Future* async_RccNotifyGlobalValidation(const txid_t& tx_id, const int32_t& rank, const int32_t& res, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCNOTIFYGLOBALVALIDATION, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << rank;
            *__cl__ << res;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccNotifyGlobalValidation(const txid_t& tx_id, const int32_t& rank, const int32_t& res) {
        rrr::Future* __fu__ = this->async_RccNotifyGlobalValidation(tx_id, rank, res);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_JanusDispatch(const std::vector<SimpleCommand>& cmd, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSDISPATCH, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << cmd;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusDispatch(const std::vector<SimpleCommand>& cmd, rrr::i32* res, TxnOutput* output, MarshallDeputy* ret_graph) {
        rrr::Future* __fu__ = this->async_JanusDispatch(cmd);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *output;
            __fu__->get_reply() >> *ret_graph;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const parent_set_t& parents, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCCOMMIT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << id;
            *__cl__ << rank;
            *__cl__ << need_validation;
            *__cl__ << parents;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const parent_set_t& parents, int32_t* res, TxnOutput* output) {
        rrr::Future* __fu__ = this->async_RccCommit(id, rank, need_validation, parents);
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
    rrr::Future* async_JanusCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const MarshallDeputy& graph, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSCOMMIT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << id;
            *__cl__ << rank;
            *__cl__ << need_validation;
            *__cl__ << graph;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusCommit(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const MarshallDeputy& graph, int32_t* res, TxnOutput* output) {
        rrr::Future* __fu__ = this->async_JanusCommit(id, rank, need_validation, graph);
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
    rrr::Future* async_JanusCommitWoGraph(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSCOMMITWOGRAPH, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << id;
            *__cl__ << rank;
            *__cl__ << need_validation;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusCommitWoGraph(const cmdid_t& id, const rank_t& rank, const int32_t& need_validation, int32_t* res, TxnOutput* output) {
        rrr::Future* __fu__ = this->async_JanusCommitWoGraph(id, rank, need_validation);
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
    rrr::Future* async_JanusInquire(const epoch_t& epoch, const txnid_t& txn_id, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSINQUIRE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << epoch;
            *__cl__ << txn_id;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusInquire(const epoch_t& epoch, const txnid_t& txn_id, MarshallDeputy* ret_graph) {
        rrr::Future* __fu__ = this->async_JanusInquire(epoch, txn_id);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret_graph;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCPREACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
            *__cl__ << cmd;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, rrr::i32* res, parent_set_t* x) {
        rrr::Future* __fu__ = this->async_RccPreAccept(txn_id, rank, cmd);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *x;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_JanusPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, const MarshallDeputy& graph, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSPREACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
            *__cl__ << cmd;
            *__cl__ << graph;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusPreAccept(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, const MarshallDeputy& graph, rrr::i32* res, MarshallDeputy* ret_graph) {
        rrr::Future* __fu__ = this->async_JanusPreAccept(txn_id, rank, cmd, graph);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *ret_graph;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_JanusPreAcceptWoGraph(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSPREACCEPTWOGRAPH, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
            *__cl__ << cmd;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusPreAcceptWoGraph(const cmdid_t& txn_id, const rank_t& rank, const std::vector<SimpleCommand>& cmd, rrr::i32* res, MarshallDeputy* ret_graph) {
        rrr::Future* __fu__ = this->async_JanusPreAcceptWoGraph(txn_id, rank, cmd);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *res;
            __fu__->get_reply() >> *ret_graph;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_RccAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const parent_set_t& p, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::RCCACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
            *__cl__ << ballot;
            *__cl__ << p;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 RccAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const parent_set_t& p, rrr::i32* res) {
        rrr::Future* __fu__ = this->async_RccAccept(txn_id, rank, ballot, p);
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
    rrr::Future* async_JanusAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const MarshallDeputy& graph, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::JANUSACCEPT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << txn_id;
            *__cl__ << rank;
            *__cl__ << ballot;
            *__cl__ << graph;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 JanusAccept(const cmdid_t& txn_id, const rrr::i32& rank, const ballot_t& ballot, const MarshallDeputy& graph, rrr::i32* res) {
        rrr::Future* __fu__ = this->async_JanusAccept(txn_id, rank, ballot, graph);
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
    rrr::Future* async_PreAcceptFebruus(const txid_t& tx_id, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::PREACCEPTFEBRUUS, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 PreAcceptFebruus(const txid_t& tx_id, rrr::i32* ret, uint64_t* timestamp) {
        rrr::Future* __fu__ = this->async_PreAcceptFebruus(tx_id);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
            __fu__->get_reply() >> *timestamp;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_AcceptFebruus(const txid_t& tx_id, const ballot_t& ballot, const uint64_t& timestamp, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::ACCEPTFEBRUUS, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << ballot;
            *__cl__ << timestamp;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 AcceptFebruus(const txid_t& tx_id, const ballot_t& ballot, const uint64_t& timestamp, rrr::i32* ret) {
        rrr::Future* __fu__ = this->async_AcceptFebruus(tx_id, ballot, timestamp);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_CommitFebruus(const txid_t& tx_id, const uint64_t& timestamp, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(RococoService::COMMITFEBRUUS, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << timestamp;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 CommitFebruus(const txid_t& tx_id, const uint64_t& timestamp, rrr::i32* ret) {
        rrr::Future* __fu__ = this->async_CommitFebruus(tx_id, timestamp);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
        }
        __fu__->release();
        return __ret__;
    }
};

} // namespace janus



