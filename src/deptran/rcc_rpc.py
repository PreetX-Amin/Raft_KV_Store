import os
from simplerpc.marshal import Marshal
from simplerpc.future import Future

ValueTimesPair = Marshal.reg_type('ValueTimesPair', [('value', 'rrr::i64'), ('times', 'rrr::i64')])

DepId = Marshal.reg_type('DepId', [('str', 'std::string'), ('id', 'rrr::i64')])

TxnInfoRes = Marshal.reg_type('TxnInfoRes', [('start_txn', 'rrr::i32'), ('total_txn', 'rrr::i32'), ('total_try', 'rrr::i32'), ('commit_txn', 'rrr::i32'), ('num_exhausted', 'rrr::i32'), ('this_latency', 'std::vector<double>'), ('last_latency', 'std::vector<double>'), ('attempt_latency', 'std::vector<double>'), ('interval_latency', 'std::vector<double>'), ('all_interval_latency', 'std::vector<double>'), ('num_try', 'std::vector<rrr::i32>')])

ServerResponse = Marshal.reg_type('ServerResponse', [('statistics', 'std::map<std::string, ValueTimesPair>'), ('cpu_util', 'double'), ('r_cnt_sum', 'rrr::i64'), ('r_cnt_num', 'rrr::i64'), ('r_sz_sum', 'rrr::i64'), ('r_sz_num', 'rrr::i64')])

ClientResponse = Marshal.reg_type('ClientResponse', [('txn_info', 'std::map<rrr::i32, TxnInfoRes>'), ('run_sec', 'rrr::i64'), ('run_nsec', 'rrr::i64'), ('period_sec', 'rrr::i64'), ('period_nsec', 'rrr::i64'), ('is_finish', 'rrr::i32'), ('n_asking', 'rrr::i64')])

Profiling = Marshal.reg_type('Profiling', [('cpu_util', 'double'), ('tx_util', 'double'), ('rx_util', 'double'), ('mem_util', 'double')])

TxDispatchRequest = Marshal.reg_type('TxDispatchRequest', [('id', 'rrr::i32'), ('tx_type', 'rrr::i32'), ('input', 'std::vector<Value>')])

TxnDispatchResponse = Marshal.reg_type('TxnDispatchResponse', [])

class MultiPaxosService(object):
    FORWARD = 0x13de9986
    PREPARE = 0x5e464fff
    ACCEPT = 0x2a97c3c5
    DECIDE = 0x32d23b85

    __input_type_info__ = {
        'Forward': ['MarshallDeputy','uint64_t'],
        'Prepare': ['uint64_t','ballot_t'],
        'Accept': ['uint64_t','uint64_t','ballot_t','MarshallDeputy'],
        'Decide': ['uint64_t','ballot_t','MarshallDeputy'],
    }

    __output_type_info__ = {
        'Forward': ['uint64_t'],
        'Prepare': ['ballot_t','uint64_t'],
        'Accept': ['ballot_t','uint64_t'],
        'Decide': [],
    }

    def __bind_helper__(self, func):
        def f(*args):
            return getattr(self, func.__name__)(*args)
        return f

    def __reg_to__(self, server):
        server.__reg_func__(MultiPaxosService.FORWARD, self.__bind_helper__(self.Forward), ['MarshallDeputy','uint64_t'], ['uint64_t'])
        server.__reg_func__(MultiPaxosService.PREPARE, self.__bind_helper__(self.Prepare), ['uint64_t','ballot_t'], ['ballot_t','uint64_t'])
        server.__reg_func__(MultiPaxosService.ACCEPT, self.__bind_helper__(self.Accept), ['uint64_t','uint64_t','ballot_t','MarshallDeputy'], ['ballot_t','uint64_t'])
        server.__reg_func__(MultiPaxosService.DECIDE, self.__bind_helper__(self.Decide), ['uint64_t','ballot_t','MarshallDeputy'], [])

    def Forward(__self__, cmd, dep_id):
        raise NotImplementedError('subclass MultiPaxosService and implement your own Forward function')

    def Prepare(__self__, slot, ballot):
        raise NotImplementedError('subclass MultiPaxosService and implement your own Prepare function')

    def Accept(__self__, slot, time, ballot, cmd):
        raise NotImplementedError('subclass MultiPaxosService and implement your own Accept function')

    def Decide(__self__, slot, ballot, cmd):
        raise NotImplementedError('subclass MultiPaxosService and implement your own Decide function')

class MultiPaxosProxy(object):
    def __init__(self, clnt):
        self.__clnt__ = clnt

    def async_Forward(__self__, cmd, dep_id):
        return __self__.__clnt__.async_call(MultiPaxosService.FORWARD, [cmd, dep_id], MultiPaxosService.__input_type_info__['Forward'], MultiPaxosService.__output_type_info__['Forward'])

    def async_Prepare(__self__, slot, ballot):
        return __self__.__clnt__.async_call(MultiPaxosService.PREPARE, [slot, ballot], MultiPaxosService.__input_type_info__['Prepare'], MultiPaxosService.__output_type_info__['Prepare'])

    def async_Accept(__self__, slot, time, ballot, cmd):
        return __self__.__clnt__.async_call(MultiPaxosService.ACCEPT, [slot, time, ballot, cmd], MultiPaxosService.__input_type_info__['Accept'], MultiPaxosService.__output_type_info__['Accept'])

    def async_Decide(__self__, slot, ballot, cmd):
        return __self__.__clnt__.async_call(MultiPaxosService.DECIDE, [slot, ballot, cmd], MultiPaxosService.__input_type_info__['Decide'], MultiPaxosService.__output_type_info__['Decide'])

    def sync_Forward(__self__, cmd, dep_id):
        __result__ = __self__.__clnt__.sync_call(MultiPaxosService.FORWARD, [cmd, dep_id], MultiPaxosService.__input_type_info__['Forward'], MultiPaxosService.__output_type_info__['Forward'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Prepare(__self__, slot, ballot):
        __result__ = __self__.__clnt__.sync_call(MultiPaxosService.PREPARE, [slot, ballot], MultiPaxosService.__input_type_info__['Prepare'], MultiPaxosService.__output_type_info__['Prepare'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Accept(__self__, slot, time, ballot, cmd):
        __result__ = __self__.__clnt__.sync_call(MultiPaxosService.ACCEPT, [slot, time, ballot, cmd], MultiPaxosService.__input_type_info__['Accept'], MultiPaxosService.__output_type_info__['Accept'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Decide(__self__, slot, ballot, cmd):
        __result__ = __self__.__clnt__.sync_call(MultiPaxosService.DECIDE, [slot, ballot, cmd], MultiPaxosService.__input_type_info__['Decide'], MultiPaxosService.__output_type_info__['Decide'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

class CopilotService(object):
    FORWARD = 0x1962e5f3
    PREPARE = 0x2a44459a
    FASTACCEPT = 0x54b4d0bc
    ACCEPT = 0x3aa8181a
    COMMIT = 0x1cc696d5

    __input_type_info__ = {
        'Forward': ['MarshallDeputy'],
        'Prepare': ['uint8_t','uint64_t','ballot_t','DepId'],
        'FastAccept': ['uint8_t','uint64_t','ballot_t','uint64_t','MarshallDeputy','DepId'],
        'Accept': ['uint8_t','uint64_t','ballot_t','uint64_t','MarshallDeputy','DepId'],
        'Commit': ['uint8_t','uint64_t','uint64_t','MarshallDeputy'],
    }

    __output_type_info__ = {
        'Forward': [],
        'Prepare': ['MarshallDeputy','ballot_t','uint64_t','status_t'],
        'FastAccept': ['ballot_t','uint64_t'],
        'Accept': ['ballot_t'],
        'Commit': [],
    }

    def __bind_helper__(self, func):
        def f(*args):
            return getattr(self, func.__name__)(*args)
        return f

    def __reg_to__(self, server):
        server.__reg_func__(CopilotService.FORWARD, self.__bind_helper__(self.Forward), ['MarshallDeputy'], [])
        server.__reg_func__(CopilotService.PREPARE, self.__bind_helper__(self.Prepare), ['uint8_t','uint64_t','ballot_t','DepId'], ['MarshallDeputy','ballot_t','uint64_t','status_t'])
        server.__reg_func__(CopilotService.FASTACCEPT, self.__bind_helper__(self.FastAccept), ['uint8_t','uint64_t','ballot_t','uint64_t','MarshallDeputy','DepId'], ['ballot_t','uint64_t'])
        server.__reg_func__(CopilotService.ACCEPT, self.__bind_helper__(self.Accept), ['uint8_t','uint64_t','ballot_t','uint64_t','MarshallDeputy','DepId'], ['ballot_t'])
        server.__reg_func__(CopilotService.COMMIT, self.__bind_helper__(self.Commit), ['uint8_t','uint64_t','uint64_t','MarshallDeputy'], [])

    def Forward(__self__, cmd):
        raise NotImplementedError('subclass CopilotService and implement your own Forward function')

    def Prepare(__self__, is_pilot, slot, ballot, dep_id):
        raise NotImplementedError('subclass CopilotService and implement your own Prepare function')

    def FastAccept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        raise NotImplementedError('subclass CopilotService and implement your own FastAccept function')

    def Accept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        raise NotImplementedError('subclass CopilotService and implement your own Accept function')

    def Commit(__self__, is_pilot, slot, dep, cmd):
        raise NotImplementedError('subclass CopilotService and implement your own Commit function')

class CopilotProxy(object):
    def __init__(self, clnt):
        self.__clnt__ = clnt

    def async_Forward(__self__, cmd):
        return __self__.__clnt__.async_call(CopilotService.FORWARD, [cmd], CopilotService.__input_type_info__['Forward'], CopilotService.__output_type_info__['Forward'])

    def async_Prepare(__self__, is_pilot, slot, ballot, dep_id):
        return __self__.__clnt__.async_call(CopilotService.PREPARE, [is_pilot, slot, ballot, dep_id], CopilotService.__input_type_info__['Prepare'], CopilotService.__output_type_info__['Prepare'])

    def async_FastAccept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        return __self__.__clnt__.async_call(CopilotService.FASTACCEPT, [is_pilot, slot, ballot, dep, cmd, dep_id], CopilotService.__input_type_info__['FastAccept'], CopilotService.__output_type_info__['FastAccept'])

    def async_Accept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        return __self__.__clnt__.async_call(CopilotService.ACCEPT, [is_pilot, slot, ballot, dep, cmd, dep_id], CopilotService.__input_type_info__['Accept'], CopilotService.__output_type_info__['Accept'])

    def async_Commit(__self__, is_pilot, slot, dep, cmd):
        return __self__.__clnt__.async_call(CopilotService.COMMIT, [is_pilot, slot, dep, cmd], CopilotService.__input_type_info__['Commit'], CopilotService.__output_type_info__['Commit'])

    def sync_Forward(__self__, cmd):
        __result__ = __self__.__clnt__.sync_call(CopilotService.FORWARD, [cmd], CopilotService.__input_type_info__['Forward'], CopilotService.__output_type_info__['Forward'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Prepare(__self__, is_pilot, slot, ballot, dep_id):
        __result__ = __self__.__clnt__.sync_call(CopilotService.PREPARE, [is_pilot, slot, ballot, dep_id], CopilotService.__input_type_info__['Prepare'], CopilotService.__output_type_info__['Prepare'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_FastAccept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        __result__ = __self__.__clnt__.sync_call(CopilotService.FASTACCEPT, [is_pilot, slot, ballot, dep, cmd, dep_id], CopilotService.__input_type_info__['FastAccept'], CopilotService.__output_type_info__['FastAccept'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Accept(__self__, is_pilot, slot, ballot, dep, cmd, dep_id):
        __result__ = __self__.__clnt__.sync_call(CopilotService.ACCEPT, [is_pilot, slot, ballot, dep, cmd, dep_id], CopilotService.__input_type_info__['Accept'], CopilotService.__output_type_info__['Accept'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Commit(__self__, is_pilot, slot, dep, cmd):
        __result__ = __self__.__clnt__.sync_call(CopilotService.COMMIT, [is_pilot, slot, dep, cmd], CopilotService.__input_type_info__['Commit'], CopilotService.__output_type_info__['Commit'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

class ClassicService(object):
    MSGSTRING = 0x56246388
    MSGMARSHALL = 0x5c43ba2a
    REELECT = 0x6bc0baab
    DISPATCH = 0x358b0ebe
    PREPARE = 0x1498b396
    COMMIT = 0x1edc4f91
    ABORT = 0x381434ae
    EARLYABORT = 0x47d3d66a
    UPGRADEEPOCH = 0x1d6b278a
    TRUNCATEEPOCH = 0x65e7e516
    ISLEADER = 0x466f57a0
    ISFPGALEADER = 0x2ce4eae0
    SIMPLECMD = 0x4d1fa800
    FAILOVERTRIG = 0x6fd6aeb5
    RPC_NULL = 0x5daca9fe

    __input_type_info__ = {
        'MsgString': ['std::string'],
        'MsgMarshall': ['MarshallDeputy'],
        'ReElect': [],
        'Dispatch': ['rrr::i64','DepId','MarshallDeputy'],
        'Prepare': ['rrr::i64','std::vector<rrr::i32>','DepId'],
        'Commit': ['rrr::i64','DepId'],
        'Abort': ['rrr::i64','DepId'],
        'EarlyAbort': ['rrr::i64'],
        'UpgradeEpoch': ['uint32_t'],
        'TruncateEpoch': ['uint32_t'],
        'IsLeader': ['locid_t'],
        'IsFPGALeader': ['locid_t'],
        'SimpleCmd': ['SimpleCommand'],
        'FailOverTrig': ['bool_t'],
        'rpc_null': [],
    }

    __output_type_info__ = {
        'MsgString': ['std::string'],
        'MsgMarshall': ['MarshallDeputy'],
        'ReElect': ['bool_t'],
        'Dispatch': ['rrr::i32','TxnOutput','uint64_t'],
        'Prepare': ['rrr::i32','bool_t','uint64_t'],
        'Commit': ['rrr::i32','bool_t','uint64_t','Profiling'],
        'Abort': ['rrr::i32','bool_t','uint64_t','Profiling'],
        'EarlyAbort': ['rrr::i32'],
        'UpgradeEpoch': ['int32_t'],
        'TruncateEpoch': [],
        'IsLeader': ['bool_t'],
        'IsFPGALeader': ['bool_t'],
        'SimpleCmd': ['rrr::i32'],
        'FailOverTrig': ['rrr::i32'],
        'rpc_null': [],
    }

    def __bind_helper__(self, func):
        def f(*args):
            return getattr(self, func.__name__)(*args)
        return f

    def __reg_to__(self, server):
        server.__reg_func__(ClassicService.MSGSTRING, self.__bind_helper__(self.MsgString), ['std::string'], ['std::string'])
        server.__reg_func__(ClassicService.MSGMARSHALL, self.__bind_helper__(self.MsgMarshall), ['MarshallDeputy'], ['MarshallDeputy'])
        server.__reg_func__(ClassicService.REELECT, self.__bind_helper__(self.ReElect), [], ['bool_t'])
        server.__reg_func__(ClassicService.DISPATCH, self.__bind_helper__(self.Dispatch), ['rrr::i64','DepId','MarshallDeputy'], ['rrr::i32','TxnOutput','uint64_t'])
        server.__reg_func__(ClassicService.PREPARE, self.__bind_helper__(self.Prepare), ['rrr::i64','std::vector<rrr::i32>','DepId'], ['rrr::i32','bool_t','uint64_t'])
        server.__reg_func__(ClassicService.COMMIT, self.__bind_helper__(self.Commit), ['rrr::i64','DepId'], ['rrr::i32','bool_t','uint64_t','Profiling'])
        server.__reg_func__(ClassicService.ABORT, self.__bind_helper__(self.Abort), ['rrr::i64','DepId'], ['rrr::i32','bool_t','uint64_t','Profiling'])
        server.__reg_func__(ClassicService.EARLYABORT, self.__bind_helper__(self.EarlyAbort), ['rrr::i64'], ['rrr::i32'])
        server.__reg_func__(ClassicService.UPGRADEEPOCH, self.__bind_helper__(self.UpgradeEpoch), ['uint32_t'], ['int32_t'])
        server.__reg_func__(ClassicService.TRUNCATEEPOCH, self.__bind_helper__(self.TruncateEpoch), ['uint32_t'], [])
        server.__reg_func__(ClassicService.ISLEADER, self.__bind_helper__(self.IsLeader), ['locid_t'], ['bool_t'])
        server.__reg_func__(ClassicService.ISFPGALEADER, self.__bind_helper__(self.IsFPGALeader), ['locid_t'], ['bool_t'])
        server.__reg_func__(ClassicService.SIMPLECMD, self.__bind_helper__(self.SimpleCmd), ['SimpleCommand'], ['rrr::i32'])
        server.__reg_func__(ClassicService.FAILOVERTRIG, self.__bind_helper__(self.FailOverTrig), ['bool_t'], ['rrr::i32'])
        server.__reg_func__(ClassicService.RPC_NULL, self.__bind_helper__(self.rpc_null), [], [])

    def MsgString(__self__, arg):
        raise NotImplementedError('subclass ClassicService and implement your own MsgString function')

    def MsgMarshall(__self__, arg):
        raise NotImplementedError('subclass ClassicService and implement your own MsgMarshall function')

    def ReElect(__self__):
        raise NotImplementedError('subclass ClassicService and implement your own ReElect function')

    def Dispatch(__self__, tid, dep_id, cmd):
        raise NotImplementedError('subclass ClassicService and implement your own Dispatch function')

    def Prepare(__self__, tid, sids, dep_id):
        raise NotImplementedError('subclass ClassicService and implement your own Prepare function')

    def Commit(__self__, tid, dep_id):
        raise NotImplementedError('subclass ClassicService and implement your own Commit function')

    def Abort(__self__, tid, dep_id):
        raise NotImplementedError('subclass ClassicService and implement your own Abort function')

    def EarlyAbort(__self__, tid):
        raise NotImplementedError('subclass ClassicService and implement your own EarlyAbort function')

    def UpgradeEpoch(__self__, curr_epoch):
        raise NotImplementedError('subclass ClassicService and implement your own UpgradeEpoch function')

    def TruncateEpoch(__self__, old_epoch):
        raise NotImplementedError('subclass ClassicService and implement your own TruncateEpoch function')

    def IsLeader(__self__, cur_pause):
        raise NotImplementedError('subclass ClassicService and implement your own IsLeader function')

    def IsFPGALeader(__self__, cur_pause):
        raise NotImplementedError('subclass ClassicService and implement your own IsFPGALeader function')

    def SimpleCmd(__self__, cmd):
        raise NotImplementedError('subclass ClassicService and implement your own SimpleCmd function')

    def FailOverTrig(__self__, pause):
        raise NotImplementedError('subclass ClassicService and implement your own FailOverTrig function')

    def rpc_null(__self__):
        raise NotImplementedError('subclass ClassicService and implement your own rpc_null function')

class ClassicProxy(object):
    def __init__(self, clnt):
        self.__clnt__ = clnt

    def async_MsgString(__self__, arg):
        return __self__.__clnt__.async_call(ClassicService.MSGSTRING, [arg], ClassicService.__input_type_info__['MsgString'], ClassicService.__output_type_info__['MsgString'])

    def async_MsgMarshall(__self__, arg):
        return __self__.__clnt__.async_call(ClassicService.MSGMARSHALL, [arg], ClassicService.__input_type_info__['MsgMarshall'], ClassicService.__output_type_info__['MsgMarshall'])

    def async_ReElect(__self__):
        return __self__.__clnt__.async_call(ClassicService.REELECT, [], ClassicService.__input_type_info__['ReElect'], ClassicService.__output_type_info__['ReElect'])

    def async_Dispatch(__self__, tid, dep_id, cmd):
        return __self__.__clnt__.async_call(ClassicService.DISPATCH, [tid, dep_id, cmd], ClassicService.__input_type_info__['Dispatch'], ClassicService.__output_type_info__['Dispatch'])

    def async_Prepare(__self__, tid, sids, dep_id):
        return __self__.__clnt__.async_call(ClassicService.PREPARE, [tid, sids, dep_id], ClassicService.__input_type_info__['Prepare'], ClassicService.__output_type_info__['Prepare'])

    def async_Commit(__self__, tid, dep_id):
        return __self__.__clnt__.async_call(ClassicService.COMMIT, [tid, dep_id], ClassicService.__input_type_info__['Commit'], ClassicService.__output_type_info__['Commit'])

    def async_Abort(__self__, tid, dep_id):
        return __self__.__clnt__.async_call(ClassicService.ABORT, [tid, dep_id], ClassicService.__input_type_info__['Abort'], ClassicService.__output_type_info__['Abort'])

    def async_EarlyAbort(__self__, tid):
        return __self__.__clnt__.async_call(ClassicService.EARLYABORT, [tid], ClassicService.__input_type_info__['EarlyAbort'], ClassicService.__output_type_info__['EarlyAbort'])

    def async_UpgradeEpoch(__self__, curr_epoch):
        return __self__.__clnt__.async_call(ClassicService.UPGRADEEPOCH, [curr_epoch], ClassicService.__input_type_info__['UpgradeEpoch'], ClassicService.__output_type_info__['UpgradeEpoch'])

    def async_TruncateEpoch(__self__, old_epoch):
        return __self__.__clnt__.async_call(ClassicService.TRUNCATEEPOCH, [old_epoch], ClassicService.__input_type_info__['TruncateEpoch'], ClassicService.__output_type_info__['TruncateEpoch'])

    def async_IsLeader(__self__, cur_pause):
        return __self__.__clnt__.async_call(ClassicService.ISLEADER, [cur_pause], ClassicService.__input_type_info__['IsLeader'], ClassicService.__output_type_info__['IsLeader'])

    def async_IsFPGALeader(__self__, cur_pause):
        return __self__.__clnt__.async_call(ClassicService.ISFPGALEADER, [cur_pause], ClassicService.__input_type_info__['IsFPGALeader'], ClassicService.__output_type_info__['IsFPGALeader'])

    def async_SimpleCmd(__self__, cmd):
        return __self__.__clnt__.async_call(ClassicService.SIMPLECMD, [cmd], ClassicService.__input_type_info__['SimpleCmd'], ClassicService.__output_type_info__['SimpleCmd'])

    def async_FailOverTrig(__self__, pause):
        return __self__.__clnt__.async_call(ClassicService.FAILOVERTRIG, [pause], ClassicService.__input_type_info__['FailOverTrig'], ClassicService.__output_type_info__['FailOverTrig'])

    def async_rpc_null(__self__):
        return __self__.__clnt__.async_call(ClassicService.RPC_NULL, [], ClassicService.__input_type_info__['rpc_null'], ClassicService.__output_type_info__['rpc_null'])

    def sync_MsgString(__self__, arg):
        __result__ = __self__.__clnt__.sync_call(ClassicService.MSGSTRING, [arg], ClassicService.__input_type_info__['MsgString'], ClassicService.__output_type_info__['MsgString'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_MsgMarshall(__self__, arg):
        __result__ = __self__.__clnt__.sync_call(ClassicService.MSGMARSHALL, [arg], ClassicService.__input_type_info__['MsgMarshall'], ClassicService.__output_type_info__['MsgMarshall'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_ReElect(__self__):
        __result__ = __self__.__clnt__.sync_call(ClassicService.REELECT, [], ClassicService.__input_type_info__['ReElect'], ClassicService.__output_type_info__['ReElect'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Dispatch(__self__, tid, dep_id, cmd):
        __result__ = __self__.__clnt__.sync_call(ClassicService.DISPATCH, [tid, dep_id, cmd], ClassicService.__input_type_info__['Dispatch'], ClassicService.__output_type_info__['Dispatch'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Prepare(__self__, tid, sids, dep_id):
        __result__ = __self__.__clnt__.sync_call(ClassicService.PREPARE, [tid, sids, dep_id], ClassicService.__input_type_info__['Prepare'], ClassicService.__output_type_info__['Prepare'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Commit(__self__, tid, dep_id):
        __result__ = __self__.__clnt__.sync_call(ClassicService.COMMIT, [tid, dep_id], ClassicService.__input_type_info__['Commit'], ClassicService.__output_type_info__['Commit'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_Abort(__self__, tid, dep_id):
        __result__ = __self__.__clnt__.sync_call(ClassicService.ABORT, [tid, dep_id], ClassicService.__input_type_info__['Abort'], ClassicService.__output_type_info__['Abort'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_EarlyAbort(__self__, tid):
        __result__ = __self__.__clnt__.sync_call(ClassicService.EARLYABORT, [tid], ClassicService.__input_type_info__['EarlyAbort'], ClassicService.__output_type_info__['EarlyAbort'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_UpgradeEpoch(__self__, curr_epoch):
        __result__ = __self__.__clnt__.sync_call(ClassicService.UPGRADEEPOCH, [curr_epoch], ClassicService.__input_type_info__['UpgradeEpoch'], ClassicService.__output_type_info__['UpgradeEpoch'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_TruncateEpoch(__self__, old_epoch):
        __result__ = __self__.__clnt__.sync_call(ClassicService.TRUNCATEEPOCH, [old_epoch], ClassicService.__input_type_info__['TruncateEpoch'], ClassicService.__output_type_info__['TruncateEpoch'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_IsLeader(__self__, cur_pause):
        __result__ = __self__.__clnt__.sync_call(ClassicService.ISLEADER, [cur_pause], ClassicService.__input_type_info__['IsLeader'], ClassicService.__output_type_info__['IsLeader'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_IsFPGALeader(__self__, cur_pause):
        __result__ = __self__.__clnt__.sync_call(ClassicService.ISFPGALEADER, [cur_pause], ClassicService.__input_type_info__['IsFPGALeader'], ClassicService.__output_type_info__['IsFPGALeader'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_SimpleCmd(__self__, cmd):
        __result__ = __self__.__clnt__.sync_call(ClassicService.SIMPLECMD, [cmd], ClassicService.__input_type_info__['SimpleCmd'], ClassicService.__output_type_info__['SimpleCmd'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_FailOverTrig(__self__, pause):
        __result__ = __self__.__clnt__.sync_call(ClassicService.FAILOVERTRIG, [pause], ClassicService.__input_type_info__['FailOverTrig'], ClassicService.__output_type_info__['FailOverTrig'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_rpc_null(__self__):
        __result__ = __self__.__clnt__.sync_call(ClassicService.RPC_NULL, [], ClassicService.__input_type_info__['rpc_null'], ClassicService.__output_type_info__['rpc_null'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

class ServerControlService(object):
    SERVER_SHUTDOWN = 0x1ed69758
    SERVER_READY = 0x3607474e
    SERVER_HEART_BEAT_WITH_DATA = 0x603db0f1
    SERVER_HEART_BEAT = 0x24e1217b

    __input_type_info__ = {
        'server_shutdown': [],
        'server_ready': [],
        'server_heart_beat_with_data': [],
        'server_heart_beat': [],
    }

    __output_type_info__ = {
        'server_shutdown': [],
        'server_ready': ['rrr::i32'],
        'server_heart_beat_with_data': ['ServerResponse'],
        'server_heart_beat': [],
    }

    def __bind_helper__(self, func):
        def f(*args):
            return getattr(self, func.__name__)(*args)
        return f

    def __reg_to__(self, server):
        server.__reg_func__(ServerControlService.SERVER_SHUTDOWN, self.__bind_helper__(self.server_shutdown), [], [])
        server.__reg_func__(ServerControlService.SERVER_READY, self.__bind_helper__(self.server_ready), [], ['rrr::i32'])
        server.__reg_func__(ServerControlService.SERVER_HEART_BEAT_WITH_DATA, self.__bind_helper__(self.server_heart_beat_with_data), [], ['ServerResponse'])
        server.__reg_func__(ServerControlService.SERVER_HEART_BEAT, self.__bind_helper__(self.server_heart_beat), [], [])

    def server_shutdown(__self__):
        raise NotImplementedError('subclass ServerControlService and implement your own server_shutdown function')

    def server_ready(__self__):
        raise NotImplementedError('subclass ServerControlService and implement your own server_ready function')

    def server_heart_beat_with_data(__self__):
        raise NotImplementedError('subclass ServerControlService and implement your own server_heart_beat_with_data function')

    def server_heart_beat(__self__):
        raise NotImplementedError('subclass ServerControlService and implement your own server_heart_beat function')

class ServerControlProxy(object):
    def __init__(self, clnt):
        self.__clnt__ = clnt

    def async_server_shutdown(__self__):
        return __self__.__clnt__.async_call(ServerControlService.SERVER_SHUTDOWN, [], ServerControlService.__input_type_info__['server_shutdown'], ServerControlService.__output_type_info__['server_shutdown'])

    def async_server_ready(__self__):
        return __self__.__clnt__.async_call(ServerControlService.SERVER_READY, [], ServerControlService.__input_type_info__['server_ready'], ServerControlService.__output_type_info__['server_ready'])

    def async_server_heart_beat_with_data(__self__):
        return __self__.__clnt__.async_call(ServerControlService.SERVER_HEART_BEAT_WITH_DATA, [], ServerControlService.__input_type_info__['server_heart_beat_with_data'], ServerControlService.__output_type_info__['server_heart_beat_with_data'])

    def async_server_heart_beat(__self__):
        return __self__.__clnt__.async_call(ServerControlService.SERVER_HEART_BEAT, [], ServerControlService.__input_type_info__['server_heart_beat'], ServerControlService.__output_type_info__['server_heart_beat'])

    def sync_server_shutdown(__self__):
        __result__ = __self__.__clnt__.sync_call(ServerControlService.SERVER_SHUTDOWN, [], ServerControlService.__input_type_info__['server_shutdown'], ServerControlService.__output_type_info__['server_shutdown'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_server_ready(__self__):
        __result__ = __self__.__clnt__.sync_call(ServerControlService.SERVER_READY, [], ServerControlService.__input_type_info__['server_ready'], ServerControlService.__output_type_info__['server_ready'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_server_heart_beat_with_data(__self__):
        __result__ = __self__.__clnt__.sync_call(ServerControlService.SERVER_HEART_BEAT_WITH_DATA, [], ServerControlService.__input_type_info__['server_heart_beat_with_data'], ServerControlService.__output_type_info__['server_heart_beat_with_data'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_server_heart_beat(__self__):
        __result__ = __self__.__clnt__.sync_call(ServerControlService.SERVER_HEART_BEAT, [], ServerControlService.__input_type_info__['server_heart_beat'], ServerControlService.__output_type_info__['server_heart_beat'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

class ClientControlService(object):
    CLIENT_GET_TXN_NAMES = 0x61a7a4c1
    CLIENT_SHUTDOWN = 0x2b82c070
    CLIENT_FORCE_STOP = 0x31472fdf
    CLIENT_RESPONSE = 0x2f07078f
    CLIENT_READY = 0x243af8ef
    CLIENT_READY_BLOCK = 0x1aa46347
    CLIENT_START = 0x63e8e583
    DISPATCHTXN = 0x669d7469

    __input_type_info__ = {
        'client_get_txn_names': [],
        'client_shutdown': [],
        'client_force_stop': [],
        'client_response': ['DepId'],
        'client_ready': [],
        'client_ready_block': [],
        'client_start': [],
        'DispatchTxn': ['TxDispatchRequest'],
    }

    __output_type_info__ = {
        'client_get_txn_names': ['std::map<rrr::i32, std::string>'],
        'client_shutdown': [],
        'client_force_stop': [],
        'client_response': ['ClientResponse'],
        'client_ready': ['rrr::i32'],
        'client_ready_block': ['rrr::i32'],
        'client_start': [],
        'DispatchTxn': ['TxReply'],
    }

    def __bind_helper__(self, func):
        def f(*args):
            return getattr(self, func.__name__)(*args)
        return f

    def __reg_to__(self, server):
        server.__reg_func__(ClientControlService.CLIENT_GET_TXN_NAMES, self.__bind_helper__(self.client_get_txn_names), [], ['std::map<rrr::i32, std::string>'])
        server.__reg_func__(ClientControlService.CLIENT_SHUTDOWN, self.__bind_helper__(self.client_shutdown), [], [])
        server.__reg_func__(ClientControlService.CLIENT_FORCE_STOP, self.__bind_helper__(self.client_force_stop), [], [])
        server.__reg_func__(ClientControlService.CLIENT_RESPONSE, self.__bind_helper__(self.client_response), ['DepId'], ['ClientResponse'])
        server.__reg_func__(ClientControlService.CLIENT_READY, self.__bind_helper__(self.client_ready), [], ['rrr::i32'])
        server.__reg_func__(ClientControlService.CLIENT_READY_BLOCK, self.__bind_helper__(self.client_ready_block), [], ['rrr::i32'])
        server.__reg_func__(ClientControlService.CLIENT_START, self.__bind_helper__(self.client_start), [], [])
        server.__reg_func__(ClientControlService.DISPATCHTXN, self.__bind_helper__(self.DispatchTxn), ['TxDispatchRequest'], ['TxReply'])

    def client_get_txn_names(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_get_txn_names function')

    def client_shutdown(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_shutdown function')

    def client_force_stop(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_force_stop function')

    def client_response(__self__, dep_id):
        raise NotImplementedError('subclass ClientControlService and implement your own client_response function')

    def client_ready(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_ready function')

    def client_ready_block(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_ready_block function')

    def client_start(__self__):
        raise NotImplementedError('subclass ClientControlService and implement your own client_start function')

    def DispatchTxn(__self__, req):
        raise NotImplementedError('subclass ClientControlService and implement your own DispatchTxn function')

class ClientControlProxy(object):
    def __init__(self, clnt):
        self.__clnt__ = clnt

    def async_client_get_txn_names(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_GET_TXN_NAMES, [], ClientControlService.__input_type_info__['client_get_txn_names'], ClientControlService.__output_type_info__['client_get_txn_names'])

    def async_client_shutdown(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_SHUTDOWN, [], ClientControlService.__input_type_info__['client_shutdown'], ClientControlService.__output_type_info__['client_shutdown'])

    def async_client_force_stop(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_FORCE_STOP, [], ClientControlService.__input_type_info__['client_force_stop'], ClientControlService.__output_type_info__['client_force_stop'])

    def async_client_response(__self__, dep_id):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_RESPONSE, [dep_id], ClientControlService.__input_type_info__['client_response'], ClientControlService.__output_type_info__['client_response'])

    def async_client_ready(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_READY, [], ClientControlService.__input_type_info__['client_ready'], ClientControlService.__output_type_info__['client_ready'])

    def async_client_ready_block(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_READY_BLOCK, [], ClientControlService.__input_type_info__['client_ready_block'], ClientControlService.__output_type_info__['client_ready_block'])

    def async_client_start(__self__):
        return __self__.__clnt__.async_call(ClientControlService.CLIENT_START, [], ClientControlService.__input_type_info__['client_start'], ClientControlService.__output_type_info__['client_start'])

    def async_DispatchTxn(__self__, req):
        return __self__.__clnt__.async_call(ClientControlService.DISPATCHTXN, [req], ClientControlService.__input_type_info__['DispatchTxn'], ClientControlService.__output_type_info__['DispatchTxn'])

    def sync_client_get_txn_names(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_GET_TXN_NAMES, [], ClientControlService.__input_type_info__['client_get_txn_names'], ClientControlService.__output_type_info__['client_get_txn_names'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_shutdown(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_SHUTDOWN, [], ClientControlService.__input_type_info__['client_shutdown'], ClientControlService.__output_type_info__['client_shutdown'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_force_stop(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_FORCE_STOP, [], ClientControlService.__input_type_info__['client_force_stop'], ClientControlService.__output_type_info__['client_force_stop'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_response(__self__, dep_id):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_RESPONSE, [dep_id], ClientControlService.__input_type_info__['client_response'], ClientControlService.__output_type_info__['client_response'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_ready(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_READY, [], ClientControlService.__input_type_info__['client_ready'], ClientControlService.__output_type_info__['client_ready'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_ready_block(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_READY_BLOCK, [], ClientControlService.__input_type_info__['client_ready_block'], ClientControlService.__output_type_info__['client_ready_block'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_client_start(__self__):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.CLIENT_START, [], ClientControlService.__input_type_info__['client_start'], ClientControlService.__output_type_info__['client_start'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

    def sync_DispatchTxn(__self__, req):
        __result__ = __self__.__clnt__.sync_call(ClientControlService.DISPATCHTXN, [req], ClientControlService.__input_type_info__['DispatchTxn'], ClientControlService.__output_type_info__['DispatchTxn'])
        if __result__[0] != 0:
            raise Exception("RPC returned non-zero error code %d: %s" % (__result__[0], os.strerror(__result__[0])))
        if len(__result__[1]) == 1:
            return __result__[1][0]
        elif len(__result__[1]) > 1:
            return __result__[1]

