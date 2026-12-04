.PHONY: all build test clean

all:
	$(MAKE) build test

build:
	ninja -C out

test:
	@nicely --cpus 1..8 --key app:make-test -- ctest -j {cpus}

clean:
	rm -rf out
