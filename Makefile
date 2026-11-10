# BLAST build. Programs are written to bin/ (ignored by .gitignore).
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
CXXFLAGS += -Iinclude
PYTHON   ?= python3
HDRS     := $(wildcard include/blast/*.h)

all: bin/sender bin/receiver bin/protocol_test bin/sender_unit bin/receiver_unit

bin/sender: src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/receiver: src/receiver/receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/test_receiver: tests/test_receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/protocol_test: tests/protocol_test.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/sender_unit: tests/sender_unit.cpp src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/receiver_unit: tests/receiver_unit.cpp src/receiver/receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/sender_sanitized: src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin/sender_unit_sanitized: tests/sender_unit.cpp src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin/receiver_sanitized: src/receiver/receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin/receiver_unit_sanitized: tests/receiver_unit.cpp src/receiver/receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -o $@ $<

bin:
	mkdir -p bin

test: bin/protocol_test bin/sender_unit bin/receiver_unit
	./bin/protocol_test
	./bin/sender_unit
	./bin/receiver_unit

test-sender: bin/sender
	$(PYTHON) tests/sender_integration.py

test-receiver: bin/receiver
	$(PYTHON) tests/receiver_integration.py

test-system: bin/sender bin/receiver
	$(PYTHON) tests/system_integration.py

test-integration: test-sender test-receiver test-system

check: test test-integration

test-sanitize: bin/sender_sanitized bin/sender_unit_sanitized bin/receiver_sanitized bin/receiver_unit_sanitized
	./bin/sender_unit_sanitized
	./bin/receiver_unit_sanitized
	$(PYTHON) tests/sender_integration.py --sender bin/sender_sanitized
	$(PYTHON) tests/receiver_integration.py --receiver bin/receiver_sanitized
	$(PYTHON) tests/system_integration.py --sender bin/sender_sanitized --receiver bin/receiver_sanitized

clean:
	rm -rf bin

.PHONY: all test test-sender test-receiver test-system test-integration check test-sanitize clean
