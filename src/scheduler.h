#ifndef GPU_SCHEDULING_SCHEDULER_H
#define GPU_SCHEDULING_SCHEDULER_H
 
#include <map>
#include <queue>
#include <set>
#include <unordered_map>
#include <vector>
 
#include "machine_state.h"
#include "models.h"
 
// ────────────────────────────────────────────────
//  资源快照：某台服务器在某时刻的可用资源量
// ────────────────────────────────────────────────
struct ResourceSnapshot {
    int gpu    = 0;
    int cpu    = 0;
    int memory = 0;
};
 
// ────────────────────────────────────────────────
//  服务器资源时间线
//  用差分方式维护：在 t 时刻有任务开始/结束时记录资源变化，
//  queryAvailable(t) 可得到 [t, +∞) 内最紧张时刻的可用资源。
// ────────────────────────────────────────────────
class ServerTimeline {
public:
    explicit ServerTimeline(const ServerSpec& spec);
 
    // 查询从 t_start 开始、持续 duration 个时间片内，
    // 每个时间片都能满足的最大可用资源（取区间内最小值）
    ResourceSnapshot queryMin(long long t_start, int duration) const;
 
    // 预留资源：[t_start, t_start+duration) 内扣除资源
    void reserve(long long t_start, int duration, int gpu, int cpu, int mem);
 
    // 释放资源（任务完成时调用，等价于 reserve 的逆操作）
    void release(long long t_start, int duration, int gpu, int cpu, int mem);
 
    // 找到能容纳该任务的最早开始时间（>= earliest）
    long long findEarliestStart(long long earliest, int duration,
                                 int gpu, int cpu, int mem) const;
 
    const ServerSpec& getSpec() const { return spec_; }
 
private:
    ServerSpec spec_;
 
    // 差分事件表：key=时间点，value=在该时间点资源的变化量（正=释放，负=占用）
    std::map<long long, ResourceSnapshot> delta_;
 
    // 在 [t, +∞) 的所有时间点上累计后，得到时间点 t 之后的可用资源前缀最小值
    // 内部辅助：从 delta_ 重建前缀和后查询
    ResourceSnapshot snapshotAt(long long t) const;
};
 
// ────────────────────────────────────────────────
//  完成事件（最小堆）
// ────────────────────────────────────────────────
struct FinishEvent {
    long long finish_time;
    int       server_id;
    int       job_id;
    RunningJob running_job;
    bool operator>(const FinishEvent& o) const;
};
 
// ────────────────────────────────────────────────
//  Backfilling 调度器
//
//  算法流程（EASY Backfilling + 优先级感知）：
//  1. 按 (release_time ASC, weight DESC, duration ASC, job_id ASC) 对任务排序，
//     得到"优先级队列"（静态有序列表）。
//  2. 事件驱动主循环：
//     a. 处理当前时刻已完成的任务，释放资源（同时更新 ServerTimeline）。
//     b. 将已到达的任务加入等待列表 waiting_。
//     c. 对 waiting_ 中的任务（已按优先级排好序）依次尝试立即启动：
//        - 能启动 → 启动，更新时间线，从 waiting_ 移除。
//        - 不能启动 → 为其预计算"最早可开始时间" shadow_time，
//          并尝试用后续任务做 Backfill（在不推迟该任务的前提下填充空隙）。
//     d. 跳到下一个事件时间点。
//  3. GPU 分配策略：在满足约束的前提下尽量多分配 GPU（减少显存空闲 E_memory）。
//  4. 服务器选择策略：Best-Fit（剩余资源最少但足够用的服务器），减少碎片。
// ────────────────────────────────────────────────
class BackfillScheduler {
public:
    BackfillScheduler(std::vector<ServerSpec> servers, std::vector<Job> jobs);
 
    std::vector<ScheduleRecord> schedule();
 
private:
    // ── 数据成员 ──────────────────────────────────
    std::vector<ServerSpec>    servers_;
    std::vector<Job>           jobs_;       // 按优先级排序后的任务列表
    std::vector<MachineState>  machines_;   // 运行时资源状态（用于实际启动）
    std::vector<ServerTimeline> timelines_; // 时间线（用于 shadow time 计算）
    std::unordered_map<int, int> machine_idx_; // server_id → index
 
    // job_id → 可行 (machine_index, min_gpu_needed) 列表
    std::unordered_map<int, std::vector<std::pair<int,int>>> feasible_;
 
    // 等待调度的任务（保持优先级顺序）
    std::vector<Job> waiting_;
 
    // ── 内部方法 ──────────────────────────────────
 
    void buildFeasible();
 
    // 计算任务在指定服务器上实际分配的 GPU 数（尽量多分）
    int allocGpu(const Job& job, int machine_idx, int available_gpu) const;
 
    // 尝试立即在某台服务器上启动任务（Best-Fit 选服务器）
    // 返回 true 表示成功，record/event 被填充
    bool tryStartNow(const Job& job, long long t,
                     ScheduleRecord& record, FinishEvent& event);
 
    // 为任务计算最早可开始时间及对应服务器（用于 shadow time）
    // 返回 {earliest_time, machine_index, gpu_alloc}，找不到返回 {LLONG_MAX,...}
    struct Reservation { long long time; int midx; int gpu; };
    Reservation computeShadow(const Job& job, long long t_now) const;
 
    // 判断 candidate 是否可以在不晚于 shadow_time 完成的前提下回填
    bool canBackfill(const Job& candidate, long long t_now,
                     long long shadow_time) const;
 
    // 执行回填启动
    bool doBackfill(const Job& job, long long t_now,
                    ScheduleRecord& record, FinishEvent& event);
 
    // 下一个事件时间点
    long long nextEventTime(
        long long current_time,
        int next_arrival_idx,
        const std::priority_queue<FinishEvent,
              std::vector<FinishEvent>,
              std::greater<FinishEvent>>& heap) const;
};
 
// 兼容旧接口：原 GreedyScheduler 直接别名到 BackfillScheduler
using GreedyScheduler = BackfillScheduler;
 
#endif // GPU_SCHEDULING_SCHEDULER_H