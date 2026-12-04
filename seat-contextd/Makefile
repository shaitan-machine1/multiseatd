PREFIX ?= /usr/local
LIBDIR ?= $(PREFIX)/lib
INCLUDEDIR ?= $(PREFIX)/include
CARGO ?= cargo
TARGET_DIR ?= $(or $(CARGO_TARGET_DIR),../target)
PACKAGES := -p seat-contextd -p seat-wrapper -p lib-seat-context -p lib-seat-context-c -p seat-control -p linux-vt

.PHONY: all check sdk clean
all:
	$(CARGO) build --locked $(PACKAGES) --release --target-dir "$(TARGET_DIR)"
check:
	$(CARGO) fmt --all -- --check
	$(CARGO) test --locked $(PACKAGES) --all-targets --all-features --target-dir "$(TARGET_DIR)"
	$(CARGO) clippy --locked $(PACKAGES) --all-targets --all-features --target-dir "$(TARGET_DIR)" -- -D warnings
# Explicit SDK staging only: never starts/configures a daemon or edits the host.
sdk:
	$(CARGO) build --locked --release -p lib-seat-context-c --target-dir "$(TARGET_DIR)"
	install -d $(DESTDIR)$(LIBDIR)/pkgconfig $(DESTDIR)$(INCLUDEDIR)
	install -m755 "$(TARGET_DIR)/release/libseat_context.so" $(DESTDIR)$(LIBDIR)/libseat_context.so
	install -m644 crates/lib-seat-context/include/seat-context.h $(DESTDIR)$(INCLUDEDIR)/seat-context.h
	sed -e 's|@PREFIX@|$(PREFIX)|g' -e 's|@LIBDIR@|$(LIBDIR)|g' -e 's|@INCLUDEDIR@|$(INCLUDEDIR)|g' lib-seat-context.pc.in > $(DESTDIR)$(LIBDIR)/pkgconfig/lib-seat-context.pc
clean:
	$(CARGO) clean $(PACKAGES) --target-dir "$(TARGET_DIR)"
