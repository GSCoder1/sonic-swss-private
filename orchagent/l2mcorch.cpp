#include <arpa/inet.h>
#include <sstream>

#include "logger.h"
#include "schema.h"
#include "l2mcorch.h"

using namespace std;
using namespace swss;

extern sai_vlan_api_t*       sai_vlan_api;
extern sai_l2mc_group_api_t* sai_l2mc_group_api;
extern sai_l2mc_api_t*       sai_l2mc_api;

L2mcOrch::L2mcOrch(DBConnector *appDb, const vector<string> &tableNames,
                   PortsOrch *portsOrch) :
    Orch(appDb, tableNames),
    m_portsOrch(portsOrch)
{
}

void L2mcOrch::doTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    string table_name = consumer.getTableName();

    if (table_name == APP_L2MC_TABLE_NAME)
    {
        doL2mcTableTask(consumer);
    }
    else if (table_name == APP_L2MC_MEMBER_TABLE_NAME)
    {
        doL2mcMemberTableTask(consumer);
    }
}

void L2mcOrch::doL2mcTableTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    auto it = consumer.m_toSync.begin();
    while (it != consumer.m_toSync.end())
    {
        KeyOpFieldsValuesTuple t = it->second;
        string key = kfvKey(t);      // "Vlan100"
        string op = kfvOp(t);

        if (op == SET_COMMAND)
        {
            string enabled;
            for (auto i : kfvFieldsValues(t))
            {
                if (fvField(i) == "enabled")
                    enabled = fvValue(i);
            }

            if (enabled == "true")
            {
                if (enableL2mcOnVlan(key))
                {
                    m_l2mcEnabledVlans.insert(key);
                    SWSS_LOG_NOTICE("L2MC enabled on %s", key.c_str());
                }
                else
                {
                    SWSS_LOG_ERROR("Failed to enable L2MC on %s", key.c_str());
                }
            }
            else
            {
                if (disableL2mcOnVlan(key))
                {
                    m_l2mcEnabledVlans.erase(key);
                    SWSS_LOG_NOTICE("L2MC disabled on %s", key.c_str());
                }
            }
        }
        else if (op == DEL_COMMAND)
        {
            disableL2mcOnVlan(key);
            m_l2mcEnabledVlans.erase(key);
            SWSS_LOG_NOTICE("L2MC removed from %s", key.c_str());
        }

        it = consumer.m_toSync.erase(it);
    }
}

void L2mcOrch::doL2mcMemberTableTask(Consumer &consumer)
{
    SWSS_LOG_ENTER();

    auto it = consumer.m_toSync.begin();
    while (it != consumer.m_toSync.end())
    {
        KeyOpFieldsValuesTuple t = it->second;
        string key = kfvKey(t);   // "Vlan100:*:239.1.1.1:Ethernet0"
        string op = kfvOp(t);

        // Parse key by ":"
        vector<string> keys;
        string segment;
        istringstream keyStream(key);
        while (getline(keyStream, segment, ':'))
        {
            keys.push_back(segment);
        }

        if (keys.size() != 4)
        {
            SWSS_LOG_ERROR("Invalid L2MC member key: %s", key.c_str());
            it = consumer.m_toSync.erase(it);
            continue;
        }

        string vlan_name = keys[0];
        string source_ip = keys[1];
        string group_ip  = keys[2];
        string port_name = keys[3];

        if (op == SET_COMMAND)
        {
            if (addL2mcMember(vlan_name, source_ip, group_ip, port_name))
            {
                SWSS_LOG_NOTICE("L2MC member programmed: %s", key.c_str());
            }
            else
            {
                SWSS_LOG_ERROR("Failed to program L2MC member: %s", key.c_str());
            }
        }
        else if (op == DEL_COMMAND)
        {
            if (removeL2mcMember(vlan_name, source_ip, group_ip, port_name))
            {
                SWSS_LOG_NOTICE("L2MC member removed: %s", key.c_str());
            }
            else
            {
                SWSS_LOG_ERROR("Failed to remove L2MC member: %s", key.c_str());
            }
        }

        it = consumer.m_toSync.erase(it);
    }
}

string L2mcOrch::getGroupKey(const string &vlanName,
                              const string &sourceIp,
                              const string &groupIp)
{
    return vlanName + ":" + sourceIp + ":" + groupIp;
}

bool L2mcOrch::enableL2mcOnVlan(const string &vlanName)
{
    Port vlan;
    if (!m_portsOrch->getPort(vlanName, vlan))
    {
        SWSS_LOG_ERROR("VLAN %s not found", vlanName.c_str());
        return false;
    }

    // Enable IGMP snooping
    sai_attribute_t attr;
    attr.id = SAI_VLAN_ATTR_CUSTOM_IGMP_SNOOPING_ENABLE;
    attr.value.booldata = true;

    sai_status_t status = sai_vlan_api->set_vlan_attribute(vlan.m_vlan_info.vlan_oid, &attr);
    if (status != SAI_STATUS_SUCCESS)
    {
        SWSS_LOG_ERROR("Failed to enable IGMP snooping on %s: %d",
                       vlanName.c_str(), status);
        return false;
    }

    // Set multicast lookup key type
    attr.id = SAI_VLAN_ATTR_IPV4_MCAST_LOOKUP_KEY_TYPE;
    attr.value.s32 = SAI_VLAN_MCAST_LOOKUP_KEY_TYPE_XG_AND_SG;

    status = sai_vlan_api->set_vlan_attribute(vlan.m_vlan_info.vlan_oid, &attr);
    if (status != SAI_STATUS_SUCCESS)
    {
        SWSS_LOG_ERROR("Failed to set mcast lookup type on %s: %d",
                       vlanName.c_str(), status);
        return false;
    }

    return true;
}

bool L2mcOrch::disableL2mcOnVlan(const string &vlanName)
{
    Port vlan;
    if (!m_portsOrch->getPort(vlanName, vlan))
    {
        SWSS_LOG_ERROR("VLAN %s not found", vlanName.c_str());
        return false;
    }

    sai_attribute_t attr;
    attr.id = SAI_VLAN_ATTR_CUSTOM_IGMP_SNOOPING_ENABLE;
    attr.value.booldata = false;

    sai_status_t status = sai_vlan_api->set_vlan_attribute(vlan.m_vlan_info.vlan_oid, &attr);
    if (status != SAI_STATUS_SUCCESS)
    {
        SWSS_LOG_ERROR("Failed to disable IGMP snooping on %s: %d",
                       vlanName.c_str(), status);
        return false;
    }

    return true;
}

bool L2mcOrch::addL2mcMember(const string &vlanName,
                              const string &sourceIp,
                              const string &groupIp,
                              const string &portName)
{
    Port vlan;
    if (!m_portsOrch->getPort(vlanName, vlan))
    {
        SWSS_LOG_ERROR("VLAN %s not found", vlanName.c_str());
        return false;
    }

    Port port;
    if (!m_portsOrch->getPort(portName, port))
    {
        SWSS_LOG_ERROR("Port %s not found", portName.c_str());
        return false;
    }

    string groupKey = getGroupKey(vlanName, sourceIp, groupIp);

    // Step 1: Create L2MC group if it doesn't exist
    if (m_l2mcGroups.find(groupKey) == m_l2mcGroups.end())
    {
        sai_object_id_t group_oid;
        sai_status_t status = sai_l2mc_group_api->create_l2mc_group(
            &group_oid, gSwitchId, 0, nullptr);

        if (status != SAI_STATUS_SUCCESS)
        {
            SWSS_LOG_ERROR("Failed to create L2MC group: %d", status);
            return false;
        }

        L2mcGroupEntry entry;
        entry.group_oid = group_oid;
        m_l2mcGroups[groupKey] = entry;

        // Step 3: Create L2MC entry (ties VLAN+src+grp to the group)
        sai_l2mc_entry_t l2mc_entry;
        l2mc_entry.switch_id = gSwitchId;
        l2mc_entry.bv_id = vlan.m_vlan_info.vlan_oid;

        if (sourceIp == "*")
        {
            l2mc_entry.type = SAI_L2MC_ENTRY_TYPE_XG;
            l2mc_entry.source.addr.ip4 = 0;
        }
        else
        {
            l2mc_entry.type = SAI_L2MC_ENTRY_TYPE_SG;
            inet_pton(AF_INET, sourceIp.c_str(), &l2mc_entry.source.addr.ip4);
        }

        inet_pton(AF_INET, groupIp.c_str(), &l2mc_entry.destination.addr.ip4);

        sai_attribute_t entry_attr;
        entry_attr.id = SAI_L2MC_ENTRY_ATTR_OUTPUT_GROUP_ID;
        entry_attr.value.oid = group_oid;

        status = sai_l2mc_api->create_l2mc_entry(&l2mc_entry, 1, &entry_attr);
        if (status != SAI_STATUS_SUCCESS)
        {
            SWSS_LOG_ERROR("Failed to create L2MC entry: %d", status);
            return false;
        }

        SWSS_LOG_NOTICE("Created L2MC group and entry for %s", groupKey.c_str());
    }

    // Step 2: Create L2MC group member (add port to group)
    L2mcGroupEntry &groupEntry = m_l2mcGroups[groupKey];

    if (groupEntry.member_oids.find(portName) != groupEntry.member_oids.end())
    {
        SWSS_LOG_NOTICE("Port %s already member of group %s",
                        portName.c_str(), groupKey.c_str());
        return true;
    }

    sai_attribute_t member_attrs[2];
    member_attrs[0].id = SAI_L2MC_GROUP_MEMBER_ATTR_L2MC_GROUP_ID;
    member_attrs[0].value.oid = groupEntry.group_oid;
    member_attrs[1].id = SAI_L2MC_GROUP_MEMBER_ATTR_L2MC_OUTPUT_ID;
    member_attrs[1].value.oid = port.m_bridge_port_id;

    sai_object_id_t member_oid;
    sai_status_t status = sai_l2mc_group_api->create_l2mc_group_member(
        &member_oid, gSwitchId, 2, member_attrs);


        if (status != SAI_STATUS_SUCCESS)
    {
        SWSS_LOG_ERROR("Failed to create L2MC group member: %d", status);
        return false;
    }

    groupEntry.member_oids[portName] = member_oid;

    SWSS_LOG_NOTICE("Added port %s to L2MC group %s",
                    portName.c_str(), groupKey.c_str());
    return true;
}

bool L2mcOrch::removeL2mcMember(const string &vlanName,
                                 const string &sourceIp,
                                 const string &groupIp,
                                 const string &portName)
{
    string groupKey = getGroupKey(vlanName, sourceIp, groupIp);

    auto groupIt = m_l2mcGroups.find(groupKey);
    if (groupIt == m_l2mcGroups.end())
    {
        SWSS_LOG_ERROR("L2MC group %s not found", groupKey.c_str());
        return false;
    }

    L2mcGroupEntry &groupEntry = groupIt->second;

    // Step 1: Remove group member
    auto memberIt = groupEntry.member_oids.find(portName);
    if (memberIt == groupEntry.member_oids.end())
    {
        SWSS_LOG_ERROR("Port %s not member of group %s",
                       portName.c_str(), groupKey.c_str());
        return false;
    }

    sai_status_t status = sai_l2mc_group_api->remove_l2mc_group_member(
        memberIt->second);
    if (status != SAI_STATUS_SUCCESS)
    {
        SWSS_LOG_ERROR("Failed to remove L2MC group member: %d", status);
        return false;
    }

    groupEntry.member_oids.erase(memberIt);

    // Step 2 & 3: If last member, remove entry and group
    if (groupEntry.member_oids.empty())
    {
        Port vlan;
        if (m_portsOrch->getPort(vlanName, vlan))
        {
            sai_l2mc_entry_t l2mc_entry;
            l2mc_entry.switch_id = gSwitchId;
            l2mc_entry.bv_id = vlan.m_vlan_info.vlan_oid;

            if (sourceIp == "*")
            {
                l2mc_entry.type = SAI_L2MC_ENTRY_TYPE_XG;
                l2mc_entry.source.addr.ip4 = 0;
            }
            else
            {
                l2mc_entry.type = SAI_L2MC_ENTRY_TYPE_SG;
                inet_pton(AF_INET, sourceIp.c_str(),
                          &l2mc_entry.source.addr.ip4);
            }

            inet_pton(AF_INET, groupIp.c_str(),
                      &l2mc_entry.destination.addr.ip4);

            status = sai_l2mc_api->remove_l2mc_entry(&l2mc_entry);
            if (status != SAI_STATUS_SUCCESS)
            {
                SWSS_LOG_ERROR("Failed to remove L2MC entry: %d", status);
            }
        }

        // Remove the group itself
        status = sai_l2mc_group_api->remove_l2mc_group(groupEntry.group_oid);
        if (status != SAI_STATUS_SUCCESS)
        {
            SWSS_LOG_ERROR("Failed to remove L2MC group: %d", status);
            return false;
        }

        m_l2mcGroups.erase(groupIt);
        SWSS_LOG_NOTICE("Removed L2MC group %s (last member)", groupKey.c_str());
    }

    return true;
}