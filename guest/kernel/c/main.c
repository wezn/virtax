#define pr_fmt(fmt) KBUILD_MODNAME ": " fmt

#include <linux/atomic.h>
#include <linux/init.h>
#include <linux/io.h>
#include <linux/irq_work.h>
#include <linux/kobject.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/pid.h>
#include <linux/random.h>
#include <linux/sched/signal.h>
#include <linux/sysfs.h>
#include <linux/time64.h>
#include <linux/timekeeping.h>
#include <linux/workqueue.h>
#ifdef CONFIG_ARM64
#include "arm64.h"
#else
#include <asm/nmi.h>
#define VIRTAX_PAGE 0xd0000UL
#endif
#define VIRTAX_SIGNAL 40
#define VIRTAX_RANDOM 64

struct virtax_page;

struct virtax_taken {
	u64 sequence;
	u64 time;
	u32 why;
	u8 random[VIRTAX_RANDOM];
	u64 resumes;
	u64 resumed;
};

int virtax_guest_ready(const struct virtax_page *page);
u64 virtax_guest_sequence(const struct virtax_page *page);
u64 virtax_guest_resumes(const struct virtax_page *page);
void virtax_guest_know_resumes(struct virtax_page *page);
void virtax_guest_take(struct virtax_page *page, struct virtax_taken *taken);
const char *virtax_guest_why(u32 why);
void virtax_guest_forget(struct virtax_taken *taken);

static struct virtax_page *page;
static atomic64_t seen;
static atomic64_t seen_resumes;
static DEFINE_MUTEX(lock);
static u64 last_sequence;
static u64 last_resumes;
static u32 last_why;
static struct kobject *directory;

static void set_clock(u64 time, struct timespec64 *clock, int *set)
{
	*clock = ns_to_timespec64(time);
	*set = do_settimeofday64(clock);
}

static void restore(struct work_struct *work)
{
	struct virtax_taken taken;
	struct timespec64 clock;
	struct pid *init;
	bool carried;
	int set, told = -ESRCH;

	mutex_lock(&lock);
	virtax_guest_take(page, &taken);
	carried = taken.sequence != last_sequence;
	if (!carried && taken.resumes == last_resumes) {
		virtax_guest_forget(&taken);
		mutex_unlock(&lock);
		return;
	}
	if (!carried) {
		set_clock(taken.resumed, &clock, &set);
		virtax_guest_forget(&taken);
		last_resumes = taken.resumes;
		mutex_unlock(&lock);
		pr_info("resumed %llu: clock %s to %ptTs\n", taken.resumes,
			set ? "not set" : "set", &clock.tv_sec);
		return;
	}
	set_clock(taken.resumes != last_resumes ? max(taken.time, taken.resumed) : taken.time,
		  &clock, &set);
	add_hwgenerator_randomness(taken.random, sizeof(taken.random),
				   sizeof(taken.random) * 8, false);
	virtax_guest_forget(&taken);
	last_sequence = taken.sequence;
	last_why = taken.why;
	last_resumes = taken.resumes;
	mutex_unlock(&lock);

	init = find_get_pid(1);
	if (init) {
		told = kill_pid(init, VIRTAX_SIGNAL, 1);
		put_pid(init);
	}
	pr_info("%s %llu: clock %s to %ptTs, %d random bytes given, init %s with signal %d\n",
		virtax_guest_why(taken.why), taken.sequence,
		set ? "not set" : "set", &clock.tv_sec, VIRTAX_RANDOM,
		told ? "not told" : "told", VIRTAX_SIGNAL);
}

static DECLARE_WORK(restoring, restore);

#ifdef CONFIG_ARM64
void virtax_guest_changed(void)
{
	schedule_work(&restoring);
}
#else
static void queue(struct irq_work *work)
{
	schedule_work(&restoring);
}

static DEFINE_IRQ_WORK(queueing, queue);

static bool changed(atomic64_t *seen_value, u64 now)
{
	u64 before = atomic64_read(seen_value);

	return now != before && atomic64_cmpxchg(seen_value, before, now) == before;
}

static int nmi(unsigned int type, struct pt_regs *regs)
{
	bool carried = changed(&seen, virtax_guest_sequence(page));
	bool resumed = changed(&seen_resumes, virtax_guest_resumes(page));

	if (!carried && !resumed)
		return NMI_DONE;
	irq_work_queue(&queueing);
	return NMI_HANDLED;
}

#endif

static ssize_t restored_show(struct kobject *object, struct kobj_attribute *attribute,
			     char *buffer)
{
	ssize_t length;

	mutex_lock(&lock);
	length = sysfs_emit(buffer, "%llu %s\n", last_sequence, virtax_guest_why(last_why));
	mutex_unlock(&lock);
	return length;
}

static struct kobj_attribute restored = __ATTR_RO_MODE(restored, 0444);

static int __init virtax_guest_init(void)
{
	int error;

#ifdef CONFIG_ARM64
	page = virtax_arm_page();
	if (IS_ERR(page))
		return PTR_ERR(page);
#else
	page = memremap(VIRTAX_PAGE, PAGE_SIZE, MEMREMAP_WB);
#endif
	if (!page)
		return -ENOMEM;
	if (!virtax_guest_ready(page)) {
		error = -ENODEV;
		goto unmap;
	}
	atomic64_set(&seen, virtax_guest_sequence(page));
	last_sequence = atomic64_read(&seen);
	atomic64_set(&seen_resumes, virtax_guest_resumes(page));
	last_resumes = atomic64_read(&seen_resumes);
	directory = kobject_create_and_add("virtax", kernel_kobj);
	if (!directory) {
		error = -ENOMEM;
		goto unmap;
	}
	error = sysfs_create_file(directory, &restored.attr);
	if (error)
		goto remove;
#ifdef CONFIG_ARM64
	error = virtax_arm_listen();
#else
	error = register_nmi_handler(NMI_LOCAL, nmi, 0, "virtax");
#endif
	if (error)
		goto remove;
	virtax_guest_know_resumes(page);
	pr_info("ready at sequence %llu\n", last_sequence);
	return 0;
remove:
	kobject_put(directory);
unmap:
	memunmap(page);
	return error;
}

static void __exit virtax_guest_exit(void)
{
#ifdef CONFIG_ARM64
	virtax_arm_quiet();
#else
	unregister_nmi_handler(NMI_LOCAL, "virtax");
	irq_work_sync(&queueing);
#endif
	cancel_work_sync(&restoring);
	kobject_put(directory);
	memunmap(page);
}

module_init(virtax_guest_init);
module_exit(virtax_guest_exit);
MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("virtax in an oci machine: puts the clock and randomness right when the machine is carried on, then tells init; puts the clock right alone when it is resumed");
