#define pr_fmt(fmt) KBUILD_MODNAME ": " fmt
#include <linux/cpu.h>
#include <linux/interrupt.h>
#include <linux/io.h>
#include <linux/of_address.h>
#include <linux/of_irq.h>
#include <linux/pci.h>
#include <linux/reboot.h>
#include <linux/workqueue.h>
#include "arm64.h"

/* Matches vm/hotplug.rs and vm/processors.rs. The registers are read-to-clear
 * except for the per-CPU flags, which the guest explicitly acknowledges. */
#define COMPATIBLE "virtax,guest-v1"
#define UP 0
#define DOWN 4
#define EJECTED 8
#define EVENTS 12
#define SLOTS BIT(1)
#define PROCESSORS BIT(2)
#define POWER BIT(3)
#define INSERTING BIT(1)
#define REMOVING BIT(2)
#define EJECT BIT(3)

static unsigned int irq;
static void __iomem *events;
static void __iomem *processors;
static unsigned int possible;

struct virtax_page *virtax_arm_page(void)
{
	struct device_node *node = of_find_compatible_node(NULL, NULL, COMPATIBLE);
	struct resource mem;
	int err;

	if (!node)
		return ERR_PTR(-ENODEV);
	err = of_address_to_resource(node, 0, &mem);
	of_node_put(node);
	if (err || resource_size(&mem) < PAGE_SIZE)
		return ERR_PTR(-EINVAL);
	return memremap(mem.start, PAGE_SIZE, MEMREMAP_WB);
}

static void slots_changed(void)
{
	u32 up = readl(events + UP), down = readl(events + DOWN);
	struct pci_bus *bus;
	unsigned int slot;

	pci_lock_rescan_remove();
	bus = pci_find_bus(0, 0);
	if (bus) {
		for (slot = 1; slot < 32; slot++) {
			struct pci_dev *dev;

			if (!(down & BIT(slot)))
				continue;
			dev = pci_get_slot(bus, PCI_DEVFN(slot, 0));
			if (dev) {
				pci_stop_and_remove_bus_device(dev);
				pci_dev_put(dev);
			}
			writel(BIT(slot), events + EJECTED);
		}
		if (up)
			pci_rescan_bus(bus);
	}
	pci_unlock_rescan_remove();
}

static void cpus_changed(void)
{
	unsigned int cpu;

	for (cpu = 1; cpu < possible; cpu++) {
		void __iomem *reg = processors + 4 * cpu;
		u32 flags = readl(reg);
		int error;

		if (flags & INSERTING) {
			error = cpu_online(cpu) ? 0 : add_cpu(cpu);
			if (!error)
				writel(INSERTING, reg);
			else
				pr_warn("cannot online CPU %u (%d)\n", cpu, error);
		} else if (flags & REMOVING) {
			error = cpu_online(cpu) ? remove_cpu(cpu) : 0;
			if (!error)
				writel(EJECT | REMOVING, reg);
			else
				pr_warn("cannot offline CPU %u (%d)\n", cpu, error);
		}
	}
}

static void dispatch(struct work_struct *work)
{
	u32 pending = readl(events + EVENTS);

	if (pending & SLOTS)
		slots_changed();
	if (pending & PROCESSORS)
		cpus_changed();
	if (pending & POWER)
		orderly_poweroff(true);
}

static DECLARE_WORK(changes, dispatch);

static irqreturn_t event(int vector, void *data)
{
	/* A resume also pulses this SPI, without changing the event flags. */
	virtax_guest_changed();
	schedule_work_on(0, &changes);
	return IRQ_HANDLED;
}

static void unmap(void)
{
	if (processors)
		iounmap(processors);
	if (events)
		iounmap(events);
	if (irq)
		irq_dispose_mapping(irq);
}

int virtax_arm_listen(void)
{
	struct device_node *node = of_find_compatible_node(NULL, NULL, COMPATIBLE);
	struct resource slots, cpus;
	int error = -ENODEV;

	if (!node)
		return -ENODEV;
	if (of_address_to_resource(node, 1, &slots) ||
	    of_address_to_resource(node, 2, &cpus) || resource_size(&slots) < 16 ||
	    resource_size(&cpus) < 4)
		goto done;
	possible = min_t(u64, nr_cpu_ids, resource_size(&cpus) / 4);
	events = of_iomap(node, 1);
	processors = of_iomap(node, 2);
	irq = irq_of_parse_and_map(node, 0);
	if (irq && events && processors)
		error = request_irq(irq, event, 0, "virtax", &changes);
done:
	of_node_put(node);
	if (error)
		unmap();
	else
		schedule_work_on(0, &changes);
	return error;
}

void virtax_arm_quiet(void)
{
	free_irq(irq, &changes);
	cancel_work_sync(&changes);
	unmap();
}
