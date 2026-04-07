CXX := g++
CXXFLAGS := -std=c++17 -O2 -pthread -Wall -Wextra
LDFLAGS := -pthread

SERVER := flexql-server
CLIENT := flexql-client
BENCH := my_benchmark
COMPAT_BENCH := compat_benchmark

all: $(SERVER) $(CLIENT) $(BENCH) $(COMPAT_BENCH)

$(SERVER): server.cpp
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

$(CLIENT): flexql.cpp repl.cpp flexql.h
	$(CXX) $(CXXFLAGS) flexql.cpp repl.cpp -o $@ $(LDFLAGS)

$(BENCH): my_benchmark.cpp flexql.cpp flexql.h
	$(CXX) $(CXXFLAGS) my_benchmark.cpp flexql.cpp -o $@ $(LDFLAGS)

$(COMPAT_BENCH): compat_matrix_benchmark.cpp flexql.cpp flexql.h
	$(CXX) $(CXXFLAGS) compat_matrix_benchmark.cpp flexql.cpp -o $@ $(LDFLAGS)

clean:
	rm -f $(SERVER) $(CLIENT) $(BENCH) $(COMPAT_BENCH) *.o

.PHONY: all clean
