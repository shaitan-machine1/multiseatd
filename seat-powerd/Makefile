PREFIX ?= /usr/local
LIBDIR ?= $(PREFIX)/lib
INCLUDEDIR ?= $(PREFIX)/include
CARGO ?= cargo
TARGET_DIR ?= $(or $(CARGO_TARGET_DIR),../target)
PACKAGES := -p seat-powerd -p lib-seat-power -p lib-seat-power-c

.PHONY: all check sdk clean
all:
	$(CARGO) build --locked $(PACKAGES) --release --target-dir "$(TARGET_DIR)"
check:
	$(CARGO) fmt --all -- --check
	$(CARGO) test --locked $(PACKAGES) --all-targets --target-dir "$(TARGET_DIR)"
	$(CARGO) clippy --locked $(PACKAGES) --all-targets --target-dir "$(TARGET_DIR)" -- -D warnings
sdk:
	$(CARGO) build --locked --release -p lib-seat-power-c --target-dir "$(TARGET_DIR)"
	install -d $(DESTDIR)$(LIBDIR)/pkgconfig $(DESTDIR)$(INCLUDEDIR)
	install -m755 "$(TARGET_DIR)/release/libseat_power.so" $(DESTDIR)$(LIBDIR)/libseat_power.so
	install -m644 crates/lib-seat-power-c/include/seat-power.h $(DESTDIR)$(INCLUDEDIR)/seat-power.h
	sed -e 's|@PREFIX@|$(PREFIX)|g' -e 's|@LIBDIR@|$(LIBDIR)|g' -e 's|@INCLUDEDIR@|$(INCLUDEDIR)|g' lib-seat-power.pc.in > $(DESTDIR)$(LIBDIR)/pkgconfig/lib-seat-power.pc
clean:
	$(CARGO) clean $(PACKAGES) --target-dir "$(TARGET_DIR)"
