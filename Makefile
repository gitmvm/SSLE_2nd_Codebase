SHELL := /bin/sh
.PHONY: containers nodes alpine status test destroy

CLUSTER_NODES := node0 node1 node2 node3 node4
DEBIAN_IMAGE := images:debian/12
ALPINE_IMAGE := images:alpine/3.24

# Static IPv4 addresses for Incus containers
IP_node0 := 10.255.255.30
IP_node1 := 10.255.255.31
IP_node2 := 10.255.255.32
IP_node3 := 10.255.255.33
IP_node4 := 10.255.255.34
IP_mtd_alpine := 10.255.255.35

containers: nodes alpine

nodes:
	@for n in $(CLUSTER_NODES); do \
		ip_var="IP_$$n"; \
		eval "ip=\$$$${ip_var}"; \
		if incus info "$$n" >/dev/null 2>&1; then \
			echo "[ok] $$n already exists (target IP $$ip); starting if stopped..."; \
			incus start "$$n" >/dev/null 2>&1 || true; \
		else \
			echo "[create] Launching $$n from $(DEBIAN_IMAGE) with IP $$ip..."; \
			incus launch "$(DEBIAN_IMAGE)" "$$n" --device eth0,ipv4.address="$$ip"; \
		fi; \
		incus exec "$$n" -- mkdir -p /opt/consensus/mtd; \
	done

alpine:
	@if incus info mtd-alpine >/dev/null 2>&1; then \
		echo "[ok] mtd-alpine already exists (target IP $(IP_mtd_alpine)); starting if stopped..."; \
		incus start mtd-alpine >/dev/null 2>&1 || true; \
	else \
		echo "[create] Launching mtd-alpine from $(ALPINE_IMAGE) with IP $(IP_mtd_alpine)..."; \
		incus launch "$(ALPINE_IMAGE)" mtd-alpine --device eth0,ipv4.address="$(IP_mtd_alpine)"; \
	fi
	@incus exec mtd-alpine -- mkdir -p /opt/consensus/mtd

status:
	@incus list

test:
	@python3 /home/debian/ssle-consensus/run_all_tests.py

destroy:
	@for n in $(CLUSTER_NODES) mtd-alpine; do \
		if incus info "$$n" >/dev/null 2>&1; then \
			echo "[delete] Removing $$n..."; \
			incus delete --force "$$n"; \
		fi; \
	done
