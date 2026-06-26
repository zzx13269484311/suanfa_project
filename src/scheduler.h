#ifndef GPU_SCHEDULING_SCHEDULER_H
#define GPU_SCHEDULING_SCHEDULER_H

#include <chrono>
#include <climits>
#include <map>
#include <queue>
#include <random>
#include <unordered_map>
#include <vector>

#include "machine_state.h"
#include "models.h"

// ── 资源快照 / 时间线 ─────────────────────────────
struct ResourceSnapshot {
    int gpu = 0;
    int cpu = 0;
    int memory = 0;
};

class ServerTimeline {
public:
    explicit ServerTimeline(const ServerSpec& spec);

    ResourceSnapshot queryMin(long long t_start, int duration) const;
    void reserve(long long t_start, int duration, int gpu, int cpu, int mem);
    void unreserve(long long t_start, int duration, int gpu, int cpu, int mem);
    long long findEarliestStart(long long earliest, int duration,
                                int gpu, int cpu, int mem) const;
    const ServerSpec& getSpec() const { return spec_; }
    void clear();

private:
    ServerSpec spec_;
    std::map<long long, ResourceSnapshot> delta_;
    ResourceSnapshot snapshotAt(long long t) const;
};

// ── 评分（与 evaluator.py 一致）────────────────────
struct ScheduleMetrics {
    bool valid = false;
    long long E_wait = 0;
    double E_memory = 0.0;
    long long E_finish = 0;
    double combinedScore() const;
};

ScheduleMetrics evaluateSchedule(
    const std::vector<ServerSpec>& servers,
    const std::vector<Job>& jobs,
    const std::unordered_map<int, ScheduleRecord>& schedule);

// ── Backfill 初始解构造 ────────────────────────────
struct FinishEvent {
    long long finish_time;
    int server_id;
    int job_id;
    RunningJob running_job;
    bool operator>(const FinishEvent& o) const;
};

class BackfillScheduler {
public:
    BackfillScheduler(std::vector<ServerSpec> servers, std::vector<Job> jobs);
    std::unordered_map<int, ScheduleRecord> schedule();

private:
    static double dynamicScore(const Job& job, long long t);
    void buildFeasible();
    void sortWaiting(long long t);
    void removeFromWaiting(int job_id);

    bool tryStartNow(const Job& job, long long t, ScheduleRecord& record, FinishEvent& event);

    struct Reservation { long long time = LLONG_MAX; int midx = -1; int gpu = 0; };
    Reservation computeShadow(const Job& job, long long t_now) const;

    bool canBackfill(const Job& candidate, long long t_now, long long shadow_time) const;
    void tryStartAllPossible(long long t,
        std::unordered_map<int, ScheduleRecord>& records,
        std::priority_queue<FinishEvent, std::vector<FinishEvent>, std::greater<FinishEvent>>& heap);
    void tryBackfill(long long t,
        std::unordered_map<int, ScheduleRecord>& records,
        std::priority_queue<FinishEvent, std::vector<FinishEvent>, std::greater<FinishEvent>>& heap);
    long long nextEventTime(long long current_time, int next_arrival_idx,
        const std::priority_queue<FinishEvent, std::vector<FinishEvent>, std::greater<FinishEvent>>& heap) const;

    std::vector<ServerSpec> servers_;
    std::vector<Job> jobs_by_arrival_;
    std::vector<MachineState> machines_;
    std::vector<ServerTimeline> timelines_;
    std::unordered_map<int, int> machine_idx_;
    std::unordered_map<int, std::vector<std::pair<int, int>>> feasible_;
    std::vector<Job> waiting_;
};

// ── LNS 局部搜索（写在同一文件，不新增 .cpp/.h）──
class LNSOptimizer {
public:
    LNSOptimizer(std::vector<ServerSpec> servers,
                 std::vector<Job> jobs,
                 std::unordered_map<int, ScheduleRecord> initial);
    std::vector<ScheduleRecord> optimize(double time_limit_sec);

private:
    int minRequiredGpu(int midx, const Job& job) const;
    void buildFeasible();
    void rebuildTimelines();
    ScheduleRecord makeRecord(const Job& job, int midx, long long t, int gpu) const;
    bool tryReassign(int job_id);
    bool tryShiftStart(int job_id);
    bool destroyRepair(int k);
    bool acceptIfBetter();

    std::vector<ServerSpec> servers_;
    std::vector<Job> jobs_;
    std::vector<ServerTimeline> timelines_;
    std::unordered_map<int, int> machine_idx_;
    std::unordered_map<int, Job> job_map_;
    std::unordered_map<int, std::vector<std::pair<int, int>>> feasible_;
    std::unordered_map<int, ScheduleRecord> current_;
    ScheduleMetrics best_metrics_;
    std::mt19937 rng_;
};

// 兼容旧接口
using GreedyScheduler = BackfillScheduler;

#endif