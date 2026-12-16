# Embedded by the worker. Invoked by unshare --net with positional arguments.
# No changes to the host's network namespace. Drop privileges before running
# the gateway or any VMM. All the taps disappear with this namespace.
set -eu
uid=$1
index=$2
home=$3
network=$4
[ "$uid" -gt 0 ]
[ "$index" -ge 0 ] && [ "$index" -lt 255 ]
prefix=10.77.$index
/usr/sbin/ip link set lo up
echo 1 >/proc/sys/net/ipv4/ip_forward
for i in {2..17}; do
    /usr/sbin/ip tuntap add dev "vxt$i" mode tap user "$uid" multi_queue vnet_hdr
    # Hosts can inherit arp_ignore=1 from their initial namespace. Each
    # point-to-point tap must answer ARP for the gateway on its own link.
    mac=$(printf '02:77:01:00:%02x:%02x' "$index" "$i")
    /usr/sbin/ip link set "vxt$i" address "$mac" up
    /usr/sbin/ip addr add "$prefix.1/32" dev "vxt$i"
    echo 1 >"/proc/sys/net/ipv4/conf/vxt$i/rp_filter"
    /usr/sbin/ip route add "$prefix.$i/32" dev "vxt$i" src "$prefix.1"
done
if [[ $5 == internet ]]; then
    # This interface is paired with an unprivileged userspace network stack.
    # All forwarding and NAT rules below live inside this network namespace.
    /usr/sbin/ip tuntap add dev vxwan mode tap user "$uid"
    /usr/sbin/ip link set vxwan up
    /usr/sbin/ip addr add 10.0.2.100/24 dev vxwan
    /usr/sbin/ip route add default via 10.0.2.2 dev vxwan
    echo 1 >/proc/sys/net/ipv4/conf/all/rp_filter
    /usr/sbin/nft -f - <<NFT
table ip virtax {
    chain forwarding {
        type filter hook forward priority filter; policy drop;
        iifname "vxt*" oifname "vxt*" accept
        iifname "vxwan" ct state established,related accept
        oifname "vxwan" ip saddr != $prefix.0/24 drop
        oifname "vxwan" ip daddr 10.0.2.3 meta l4proto { tcp, udp } th dport 53 accept
        oifname "vxwan" ip daddr { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 169.254.0.0/16, 172.16.0.0/12, 192.0.0.0/24, 192.0.2.0/24, 192.168.0.0/16, 198.18.0.0/15, 198.51.100.0/24, 203.0.113.0/24, 224.0.0.0/3 } counter drop
        oifname "vxwan" meta l4proto { tcp, udp } accept
    }
    chain postrouting {
        type nat hook postrouting priority srcnat;
        oifname "vxwan" ip saddr $prefix.0/24 snat to 10.0.2.100
    }
}
NFT
fi
exec /usr/bin/setpriv --reuid="$uid" --regid=kvm --clear-groups --no-new-privs \
    /usr/bin/python3 -I "$home/bin/gateway.py" "$home" "$network"
