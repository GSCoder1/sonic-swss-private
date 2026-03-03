#include <unistd.h>
#include <vector>
#include <sstream>
#include <fstream>
#include <iostream>
#include <algorithm>

#include "dbconnector.h"
#include "select.h"
#include "schema.h"
#include "producerstatetable.h"
#include "l2mcmgr.h"

using namespace std;
using namespace swss;

#define SELECT_TIMEOUT 1000

int main(int argc, char **argv)
{
    Logger::linkToDbNative("l2mcmgrd");
    SWSS_LOG_ENTER();

    SWSS_LOG_NOTICE("--- Starting l2mcmgrd ---");

    try
    {
        vector<string> cfg_l2mc_tables = {
            CFG_L2MC_TABLE_NAME,
            CFG_L2MC_MEMBER_TABLE_NAME,
        };

        vector<string> state_l2mc_tables = {
            STATE_VLAN_TABLE_NAME,
        };

        DBConnector cfgDb("CONFIG_DB", 0);
        DBConnector appDb("APPL_DB", 0);
        DBConnector stateDb("STATE_DB", 0);

        L2mcMgr l2mcmgr(&cfgDb, &appDb, &stateDb,
                         cfg_l2mc_tables, state_l2mc_tables);

        std::vector<Orch *> cfgOrchList = {&l2mcmgr};

        swss::Select s;
        for (Orch *o : cfgOrchList)
        {
            s.addSelectables(o->getSelectables());
        }

        SWSS_LOG_NOTICE("starting main loop");
        while (true)
        {
            Selectable *sel;
            int ret;

            ret = s.select(&sel, SELECT_TIMEOUT);
            if (ret == Select::ERROR)
            {
                SWSS_LOG_NOTICE("Error: %s!", strerror(errno));
                continue;
            }
            if (ret == Select::TIMEOUT)
            {
                l2mcmgr.doTask();
                continue;
            }

            auto *c = (Executor *)sel;
            c->execute();
        }
    }
    catch(const std::exception &e)
    {
        SWSS_LOG_ERROR("Runtime error: %s", e.what());
    }
    return -1;
}