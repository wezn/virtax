/* Linux direct boot on the Virtax GICv3 board. */
struct virtax_page;
struct virtax_page *virtax_arm_page(void);
int virtax_arm_listen(void);
void virtax_arm_quiet(void);
void virtax_guest_changed(void);
