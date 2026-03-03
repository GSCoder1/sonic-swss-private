#ifndef __L2MCORCH__
#define __L2MCORCH__

#include "orch.h"
#include "portsorch.h"

#include <map>
#include <string>

extern "C" {
#include "sai.h"
}

namespace swss {

struct L2mcGroupEntry
{
    sai_object_id_t group_oid;
    std::map<std::string, sai_object_id_t> member_oids;  // port_name -> member_oid
};

class L2mcOrch : public Orch
{
public:
    L2mcOrch(DBConnector *appDb, const std::vector<std::string> &tableNames,
             PortsOrch *portsOrch);

private:
    PortsOrch *m_portsOrch;

    // Track L2MC groups: key = "Vlan100:*:239.1.1.1" -> group info
    std::map<std::string, L2mcGroupEntry> m_l2mcGroups;

    // Track which VLANs have L2MC enabled
    std::set<std::string> m_l2mcEnabledVlans;

    void doTask(Consumer &consumer);
    void doL2mcTableTask(Consumer &consumer);
    void doL2mcMemberTableTask(Consumer &consumer);

    bool enableL2mcOnVlan(const std::string &vlanName);
    bool disableL2mcOnVlan(const std::string &vlanName);

    bool addL2mcMember(const std::string &vlanName,
                       const std::string &sourceIp,
                       const std::string &groupIp,
                       const std::string &portName);

    bool removeL2mcMember(const std::string &vlanName,
                          const std::string &sourceIp,
                          const std::string &groupIp,
                          const std::string &portName);

    std::string getGroupKey(const std::string &vlanName,
                            const std::string &sourceIp,
                            const std::string &groupIp);
};

}

#endif