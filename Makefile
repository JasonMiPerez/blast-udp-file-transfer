# BLAST build. Programs are written to bin/ (ignored by .gitignore).
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
CXXFLAGS += -Iinclude
PYTHON   ?= python3
HDRS     := include/blast/protocol.h include/blast/net.h

all: bin/sender bin/test_receiver bin/protocol_test bin/sender_unit

bin/sender: src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/test_receiver: tests/test_receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/protocol_test: tests/protocol_test.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/sender_unit: tests/sender_unit.cpp src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/sender_sanitized: src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin/sender_unit_sanitized: tests/sender_unit.cpp src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin:
	mkdir -p bin

test: bin/protocol_test bin/sender_unit
	./bin/protocol_test
	./bin/sender_unit

test-integration: bin/sender
	$(PYTHON) tests/sender_integration.py

check: test test-integration

test-sanitize: bin/sender_sanitized bin/sender_unit_sanitized
	./bin/sender_unit_sanitized
	$(PYTHON) tests/sender_integration.py --sender bin/sender_sanitized

clean:
	rm -rf bin

.PHONY: all test test-integration check test-sanitize clean
