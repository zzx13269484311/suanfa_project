#include <algorithm>
#include <iostream>
#include <unordered_map>
#include <vector>

#include "output.h"
#include "parser.h"
#include "scheduler.h"

using namespace std;

int main() {
    ios::sync_with_stdio(false);
    cin.tie(nullptr);

    auto [servers, jobs] = readInstance(cin);
    if (jobs.empty()) return 0;

    BackfillScheduler init_scheduler(servers, jobs);
    unordered_map<int, ScheduleRecord> init_map = init_scheduler.schedule();

    double lns_limit = min(52.0, 8.0 + jobs.size() * 0.004);
    LNSOptimizer optimizer(servers, jobs, init_map);
    vector<ScheduleRecord> final_schedule = optimizer.optimize(lns_limit);

    writeScheduleRecords(cout, final_schedule);
    return 0;
}