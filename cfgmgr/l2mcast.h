#ifndef __L2MCMGR__
#define __L2MCMGR__

#include "dbconnector.h"
#include "producerstatetable.h"
#include "orch.h"

#include <set>
#include <map>
#include <string>

namespace swss {

class L2mcMgr : public Orch
{
public:
    L2mcMgr(DBConnector *cfgDb, DBConnector *appDb, DBConnector *stateDb,
            const std::vector<std::string> &tableNames,
            const std::vector<std::string> &stateTableNames);
    using Orch::doTask;

private:
    ProducerStateTable m_appL2mcTableProducer;
    ProducerStateTable m_appL2mcMemberTableProducer;

    Table m_cfgL2mcTable;
    Table m_cfgL2mcMemberTable;

    Table m_stateVlanTable;
    Table m_statePortTable;
    Table m_stateLagTable;

    std::set<std::string> m_l2mcVlans;
    std::set<std::string> m_l2mcReplay;
    bool replayDone;

    void doTask(Consumer &consumer);
    void doL2mcTableTask(Consumer &consumer);
    void doL2mcMemberTableTask(Consumer &consumer);

    bool isVlanStateOk(const std::string &vlanName);
    bool isPortStateOk(const std::string &portName);
    bool isL2mcEnabled(const std::string &vlanName);
    bool isValidMcastAddr(const std::string &ipAddr);
};

}

#endif