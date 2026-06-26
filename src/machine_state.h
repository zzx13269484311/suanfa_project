#ifndef MACHINE_STATE_H
#define MACHINE_STATE_H

#include "models.h"
#include <unordered_map>
#include <utility>

// 管理单台服务器的资源状态
class MachineState {
public:
    explicit MachineState(ServerSpec server);

    // 返回该服务器上运行该任务最少需要的 GPU 数量
    // 综合考虑显存需求和 min_gpu 下限
    int getMinRequiredGpu(const Job& job) const;

    // 查询该服务器当前最多还能分配多少张 GPU（即剩余 GPU 数量）
    int getMaxAvailableGpu() const { return remaining_gpu; }

    // 检查该服务器（无负载时）是否有能力运行此任务
    bool canEverRun(const Job& job, int gpu_used) const;

    // 检查当前剩余资源是否足够立即启动任务
    bool canStart(const Job& job, int gpu_used) const;

    // 启动任务：前提是 canStart 为 true，扣除资源并记录运行信息
    // 返回调度记录和运行任务对象
    std::pair<ScheduleRecord, RunningJob> startJob(const Job& job, long long current_time, int gpu_used);

    // 释放任务：归还资源并从运行列表中移除
    void releaseJob(const RunningJob& running_job);

    // 查询剩余资源（供调度器调试或决策）
    int getRemainingGpu()  const { return remaining_gpu; }
    int getRemainingCpu()  const { return remaining_cpu; }
    int getRemainingMemory() const { return remaining_memory; }

    const ServerSpec& getSpec() const { return spec; }

private:
    ServerSpec spec;
    int remaining_gpu;
    int remaining_cpu;
    int remaining_memory;
    // 以任务ID为键，存储正在运行的任务，便于快速释放
    std::unordered_map<int, RunningJob> running_jobs;
};

#endif