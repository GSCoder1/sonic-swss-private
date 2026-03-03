#include <algorithm>
#include <sstream>
#include <arpa/inet.h>

#include "logger.h"
#include "schema.h"
#include "l2mcmgr.h"

using namespace std;
using namespace swss;

L2mcMgr::L2mcMgr(DBConnector *cfgDb, DBConnector *appDb, DBConnector *stateDb,
                  const vector<string> &tableNames,
                  const vector<string> &stateTableNames) :
    Orch(cfgDb, tableNames),
    m_appL2mcTableProducer(appDb, APP_L2MC_TABLE_NAME),
    m_appL2mcMemberTableProducer(appDb, APP_L2MC_MEMBER_TABLE_NAME),
    m_cfgL2mcTable(cfgDb, CFG_L2MC_TABLE_NAME),
    m_cfgL2mcMemberTable(cfgDb, CFG_L2MC_MEMBER_TABLE_NAME),
    m_stateVlanTable(stateDb, STATE_VLAN_TABLE_NAME),
    m_statePortTable(stateDb, STATE_PORT_TABLE_NAME),
    m_stateLagTable(stateDb, STATE_LAG_TABLE_NAME),
    replayDone(false)
{
}

void L2mcMgr::doTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    string table_name = consumer.getTableName();

    if (table_name == CFG_L2MC_TABLE_NAME)
    {
        doL2mcTableTask(consumer);
    }
    else if (table_name == CFG_L2MC_MEMBER_TABLE_NAME)
    {
        doL2mcMemberTableTask(consumer);
    }
    else
    {
        SWSS_LOG_ERROR("Unknown table: %s", table_name.c_str());
    }
}

void L2mcMgr::doL2mcTableTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    auto it = consumer.m_toSync.begin();
    while (it != consumer.m_toSync.end())
    {
        KeyOpFieldsValuesTuple t = it->second;

        string key = kfvKey(t);
        string op = kfvOp(t);

        if (op == SET_COMMAND)
        {
            if (!isVlanStateOk(key))
            {
                SWSS_LOG_INFO("VLAN %s not ready, will retry", key.c_str());
                it++;
                continue;
            }

            string enabled;
            for (auto i : kfvFieldsValues(t))
            {
                if (fvField(i) == "enabled")
                    enabled = fvValue(i);
            }

            if (enabled != "true" && enabled != "false")
            {
                SWSS_LOG_ERROR("Invalid enabled value '%s' for %s",
                               enabled.c_str(), key.c_str());
                it = consumer.m_toSync.erase(it);
                continue;
            }

            vector<FieldValueTuple> fvs;
            fvs.push_back(FieldValueTuple("enabled", enabled));
            m_appL2mcTableProducer.set(key, fvs);

            if (enabled == "true")
                m_l2mcVlans.insert(key);
            else
                m_l2mcVlans.erase(key);

            SWSS_LOG_NOTICE("L2MC %s on %s",
                enabled == "true" ? "enabled" : "disabled", key.c_str());
        }
        else if (op == DEL_COMMAND)
        {
            m_appL2mcTableProducer.del(key);
            m_l2mcVlans.erase(key);

            SWSS_LOG_NOTICE("L2MC removed from %s", key.c_str());
        }

        it = consumer.m_toSync.erase(it);
    }
}

void L2mcMgr::doL2mcMemberTableTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    auto it = consumer.m_toSync.begin();
    while (it != consumer.m_toSync.end())
    {
        KeyOpFieldsValuesTuple t = it->second;

        string key = kfvKey(t);
        string op = kfvOp(t);

        vector<string> keys;
        string segment;
        istringstream keyStream(key);
        while (getline(keyStream, segment, '|'))
        {
            keys.push_back(segment);
        }

        if (keys.size() != 4)
        {
            SWSS_LOG_ERROR("Invalid L2MC_MEMBER key format: %s", key.c_str());
            it = consumer.m_toSync.erase(it);
            continue;
        }

        string vlan_name  = keys[0];
        string source_ip  = keys[1];
        string group_ip   = keys[2];
        string port_name  = keys[3];

        if (op == SET_COMMAND)
        {
            if (!isVlanStateOk(vlan_name))
            {
                SWSS_LOG_INFO("VLAN %s not ready, will retry", vlan_name.c_str());
                it++;
                continue;
            }

            if (!isL2mcEnabled(vlan_name))
            {
                SWSS_LOG_INFO("L2MC not enabled on %s, will retry",
                              vlan_name.c_str());
                it++;
                continue;
            }

            if (!isPortStateOk(port_name))
            {
                SWSS_LOG_INFO("Port %s not ready, will retry", port_name.c_str());
                it++;
                continue;
            }

            if (!isValidMcastAddr(group_ip))
            {
                SWSS_LOG_ERROR("Invalid multicast address: %s", group_ip.c_str());
                it = consumer.m_toSync.erase(it);
                continue;
            }

            string appKey = vlan_name + ":" + source_ip + ":"
                          + group_ip + ":" + port_name;

            vector<FieldValueTuple> fvs;
            m_appL2mcMemberTableProducer.set(appKey, fvs);

            SWSS_LOG_NOTICE("L2MC member added: %s|%s|%s on %s",
                source_ip.c_str(), group_ip.c_str(),
                port_name.c_str(), vlan_name.c_str());
        }
        else if (op == DEL_COMMAND)
        {
            string appKey = vlan_name + ":" + source_ip + ":"
                          + group_ip + ":" + port_name;

            m_appL2mcMemberTableProducer.del(appKey);

            SWSS_LOG_NOTICE("L2MC member removed: %s|%s|%s from %s",
                source_ip.c_str(), group_ip.c_str(),
                port_name.c_str(), vlan_name.c_str());
        }

        it = consumer.m_toSync.erase(it);
    }
}

bool L2mcMgr::isVlanStateOk(const std::string &vlanName)
{
    vector<FieldValueTuple> temp;
    if (m_stateVlanTable.get(vlanName, temp))
    {
        auto it = find_if(temp.begin(), temp.end(),
            [](const FieldValueTuple &t){ return fvField(t) == "state"; });
        if (it != temp.end() && fvValue(*it) == "ok")
            return true;
    }
    return false;
}

bool L2mcMgr::isPortStateOk(const std::string &portName)
{
    vector<FieldValueTuple> temp;
    if (m_statePortTable.get(portName, temp))
        return true;
    if (m_stateLagTable.get(portName, temp))
        return true;
    return false;
}

bool L2mcMgr::isL2mcEnabled(const std::string &vlanName)
{
    return m_l2mcVlans.count(vlanName) > 0;
}

bool L2mcMgr::isValidMcastAddr(const std::string &ipAddr)
{
    struct in_addr addr;
    if (inet_pton(AF_INET, ipAddr.c_str(), &addr) != 1)
        return false;
    uint32_t ip = ntohl(addr.s_addr);
    return (ip >= 0xE0000000 && ip <= 0xEFFFFFFF);
}