// In-process sampler. Records every other thread's program counter, which needs
// no root and no frame pointers: thread_get_state returns the register file of
// a thread in this task directly. Call from the process being measured.

#include <mach/mach.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <unistd.h>

enum { CAP = 4000000 };

static uint64_t pcs[CAP];
static uint64_t lrs[CAP];
static uint32_t n_pcs = 0;
static volatile int stop = 0;

static void* sampler(void* arg) {
    useconds_t interval_us = (useconds_t)(uintptr_t)arg;
    mach_port_t self = mach_thread_self();
    while (!stop && n_pcs + 256 < CAP) {
        thread_act_array_t threads = NULL;
        mach_msg_type_number_t count = 0;
        if (task_threads(mach_task_self(), &threads, &count) != KERN_SUCCESS) {
            usleep(interval_us);
            continue;
        }
        for (mach_msg_type_number_t i = 0; i < count && n_pcs < CAP; i++) {
            if (threads[i] == self) continue;
            if (thread_suspend(threads[i]) != KERN_SUCCESS) continue;
            arm_thread_state64_t state;
            mach_msg_type_number_t sc = ARM_THREAD_STATE64_COUNT;
            if (thread_get_state(threads[i], ARM_THREAD_STATE64,
                                 (thread_state_t)&state, &sc) == KERN_SUCCESS) {
                pcs[n_pcs] = arm_thread_state64_get_pc(state);
                lrs[n_pcs] = arm_thread_state64_get_lr(state);
                n_pcs++;
            }
            thread_resume(threads[i]);
        }
        for (mach_msg_type_number_t i = 0; i < count; i++)
            mach_port_deallocate(mach_task_self(), threads[i]);
        vm_deallocate(mach_task_self(), (vm_address_t)threads,
                      count * sizeof(thread_act_t));
        usleep(interval_us);
    }
    mach_port_deallocate(mach_task_self(), self);
    return NULL;
}

pthread_t opteryx_sample_start(unsigned interval_us) {
    pthread_t t;
    stop = 0;
    n_pcs = 0;
    pthread_create(&t, NULL, sampler, (void*)(uintptr_t)interval_us);
    return t;
}

uint32_t opteryx_sample_stop(pthread_t t, const char* path) {
    stop = 1;
    pthread_join(t, NULL);
    FILE* f = fopen(path, "w");
    if (f) {
        fwrite(&n_pcs, sizeof n_pcs, 1, f);
        fwrite(pcs, sizeof(uint64_t), n_pcs, f);
        fwrite(lrs, sizeof(uint64_t), n_pcs, f);
        fclose(f);
    }
    return n_pcs;
}
