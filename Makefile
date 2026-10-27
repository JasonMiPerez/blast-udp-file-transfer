# BLAST build. Programs are written to bin/ (ignored by .gitignore).
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
CXXFLAGS += -Iinclude
HDRS     := include/blast/protocol.h include/blast/net.h

all: bin/sender bin/test_receiver bin/protocol_test

bin/sender: src/sender/sender.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/test_receiver: tests/test_receiver.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin/protocol_test: tests/protocol_test.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -o $@ $<

bin:
	mkdir -p bin

test: bin/protocol_test
	./bin/protocol_test

clean:
	rm -rf bin

.PHONY: all test clean
