// Benchmark of BitmapTree against JudyL, absl::btree_map and std::map, and of BitmapTreeSet against Judy1
// g++ -std=c++20 -O3 -march=native -DNDEBUG bmpt_bench.cc -o bmpt_bench -lJudy $(pkg-config --cflags --libs absl_btree)
// ./bmpt_bench      about 1M elements, meant to fit in L3
// ./bmpt_bench 2    maps only, so many elements that each map takes at least 2 times the size of L3.
//                   std::map takes 64 bytes per element, about 15 times L3 in total
// needs glibc (mallinfo2) libjudy-dev and libabsl-dev

#include "bmpt.hh"

#include <Judy.h>
#include <absl/container/btree_map.h>
#include <malloc.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iterator>
#include <map>
#include <vector>

struct BmptMap
{
    static constexpr const char *name = "BitmapTree";
    BitmapTree<uint64_t> tree;
    BmptMap(size_t capacity) : tree(capacity) {}
    void insert(size_t idx) { tree.insert(idx, idx); }
    size_t get(size_t idx) const { uint64_t value = 0; tree.get(idx, value); return value; }
    size_t next(size_t idx) const { return tree.next(idx); }
    size_t prev(size_t idx) const { return tree.prev(idx); }
    size_t scan() const { size_t sum = 0; for (auto [idx, value] : tree) sum += idx + value; return sum; }
    void erase(size_t idx) { tree.erase(idx); }
};

struct JudyLMap
{
    static constexpr const char *name = "JudyL";
    Pvoid_t judy = nullptr;
    JudyLMap(size_t) {}
    ~JudyLMap() { JudyLFreeArray(&judy, PJE0); }
    void insert(size_t idx) { *(Word_t *)JudyLIns(&judy, idx, PJE0) = idx; }
    size_t get(size_t idx) const { return *(Word_t *)JudyLGet(judy, idx, PJE0); }
    size_t next(size_t idx) const { Word_t i = idx; return JudyLNext(judy, &i, PJE0) ? i : size_t(-1); }
    size_t prev(size_t idx) const { Word_t i = idx; return JudyLPrev(judy, &i, PJE0) ? i : size_t(-1); }
    size_t scan() const
    {
        size_t sum = 0;
        Word_t idx = 0;
        for (PPvoid_t v = JudyLFirst(judy, &idx, PJE0); v; v = JudyLNext(judy, &idx, PJE0))
            sum += idx + *(Word_t *)v;
        return sum;
    }
    void erase(size_t idx) { JudyLDel(&judy, idx, PJE0); }
};

// std::map and containers with the same interface
template <typename M>
struct StdLikeMap
{
    M map;
    StdLikeMap(size_t) {}
    void insert(size_t idx) { map.emplace(idx, idx); }
    size_t get(size_t idx) const { return map.find(idx)->second; }
    size_t next(size_t idx) const { auto it = map.upper_bound(idx); return it == map.end() ? size_t(-1) : it->first; }
    size_t prev(size_t idx) const { auto it = map.lower_bound(idx); return it == map.begin() ? size_t(-1) : std::prev(it)->first; }
    size_t scan() const { size_t sum = 0; for (auto &[idx, value] : map) sum += idx + value; return sum; }
    void erase(size_t idx) { map.erase(idx); }
};

struct BmptSet
{
    static constexpr const char *name = "BitmapTreeSet";
    BitmapTreeSet tree;
    BmptSet(size_t capacity) : tree(capacity) {}
    void insert(size_t idx) { tree.set(idx); }
    size_t get(size_t idx) const { return tree.test(idx); }
    size_t next(size_t idx) const { return tree.next(idx); }
    size_t prev(size_t idx) const { return tree.prev(idx); }
    size_t scan() const { size_t sum = 0; for (size_t idx : tree) sum += idx; return sum; }
    void erase(size_t idx) { tree.unset(idx); }
};

struct JudySet
{
    static constexpr const char *name = "Judy1";
    Pvoid_t judy = nullptr;
    JudySet(size_t) {}
    ~JudySet() { Judy1FreeArray(&judy, PJE0); }
    void insert(size_t idx) { Judy1Set(&judy, idx, PJE0); }
    size_t get(size_t idx) const { return Judy1Test(judy, idx, PJE0); }
    size_t next(size_t idx) const { Word_t i = idx; return Judy1Next(judy, &i, PJE0) ? i : size_t(-1); }
    size_t prev(size_t idx) const { Word_t i = idx; return Judy1Prev(judy, &i, PJE0) ? i : size_t(-1); }
    size_t scan() const
    {
        size_t sum = 0;
        Word_t idx = 0;
        for (int found = Judy1First(judy, &idx, PJE0); found; found = Judy1Next(judy, &idx, PJE0))
            sum += idx;
        return sum;
    }
    void erase(size_t idx) { Judy1Unset(&judy, idx, PJE0); }
};

// Keys are computed rather than stored, so that they do not take memory and cache from the containers
struct Workload
{
    const char *name;
    size_t capacity; // power of two
    size_t size;
    size_t run;      // keys come in runs of this many, runs are in random order
    bool ascending;
    double bytes;    // per element in the most compact of the maps

    // i-th key to insert, all keys are different
    size_t key(size_t i) const
    {
        if (ascending)
            return i;
        // each step maps [0, capacity / run) onto itself without collisions
        const size_t mask = capacity / run - 1;
        const int shift = std::bit_width(mask) / 2 + 1;
        size_t x = i / run;
        x = x * 0x9E3779B97F4A7C15ULL & mask;
        x ^= x >> shift;
        x = x * 0xD6E8FEB86659FD93ULL & mask;
        x ^= x >> shift;
        x = x * 0xCA5A826395121157ULL & mask;
        x ^= x >> shift;
        return x * run + i % run;
    }
};

size_t allocated()
{
    const auto info = mallinfo2();
    return info.uordblks + info.hblkhd;
}

using Clock = std::chrono::steady_clock;

template <typename F>
double ns_per_op(size_t ops, F &&f)
{
    const auto start = Clock::now();
    f();
    return std::chrono::duration<double, std::nano>(Clock::now() - start).count() / ops;
}

using Row = std::array<double, 7>; // insert, get, next, prev, scan, erase, bytes

// checksum is made of results of next and prev, which have to be the same for all containers
template <typename C>
Row run(const Workload &workload, const std::vector<size_t> &queries, size_t &checksum)
{
    Row row;
    const size_t before = allocated();
    {
        C c(workload.capacity);
        std::vector<size_t> batch(1 << 14);
        Clock::duration inserting{};
        for (size_t i = 0; i < workload.size; i += batch.size())
        {
            const size_t count = std::min(batch.size(), workload.size - i);
            for (size_t j = 0; j < count; ++j)
                batch[j] = workload.key(i + j);
            const auto start = Clock::now();
            for (size_t j = 0; j < count; ++j)
                c.insert(batch[j]);
            inserting += Clock::now() - start;
        }
        row[0] = std::chrono::duration<double, std::nano>(inserting).count() / workload.size;
        row[6] = allocated() - before - batch.size() * sizeof(size_t);

        size_t got = 0, scanned = 0, sum = 0;
        row[1] = ns_per_op(queries.size(), [&] { for (size_t idx : queries) got += c.get(idx); });
        row[2] = ns_per_op(queries.size(), [&] { for (size_t idx : queries) sum += c.next(idx); });
        row[3] = ns_per_op(queries.size(), [&] { for (size_t idx : queries) sum += c.prev(idx); });
        row[4] = ns_per_op(workload.size, [&] { scanned = c.scan(); });
        row[5] = ns_per_op(queries.size(), [&] { for (size_t idx : queries) c.erase(idx); });
        if (!got || !scanned)
            std::abort();
        checksum = sum;
    }
    malloc_trim(0);
    return row;
}

int main(int argc, char *argv[])
{
    const double l3 = sysconf(_SC_LEVEL3_CACHE_SIZE);
    const double times_l3 = argc > 1 ? std::atof(argv[1]) : 0;
    if (argc > 2 || (argc == 2 && !(times_l3 > 0 && l3 > 0)))
    {
        std::printf("usage: %s [times L3]\n", argv[0]);
        return 1;
    }

    constexpr size_t M = 1 << 20;
    const size_t rounds = times_l3 ? 1 : 7;
    const Workload workloads[] = {
        {"100% full, ascending insert", M, M, 1, true, 8.2},
        {"50% full, random", M * 2, M, 1, false, 10.5},
        {"7% full, runs of 4096", M * 16, M / 8 * 9, 4096, false, 9},
        {"7% full, random", M * 16, M / 8 * 9, 1, false, 15},
        {"2% full, random", M * 64, M / 4 * 5, 1, false, 14},
    };
    struct Container { const char *name; Row (*run)(const Workload &, const std::vector<size_t> &, size_t &); };
    std::vector<Container> containers = {{BmptMap::name, run<BmptMap>}, {JudyLMap::name, run<JudyLMap>}, {"btree_map", run<StdLikeMap<absl::btree_map<size_t, uint64_t>>>}, {"std::map", run<StdLikeMap<std::map<size_t, uint64_t>>>}};
    if (!times_l3)
    {
        containers.push_back({BmptSet::name, run<BmptSet>});
        containers.push_back({JudySet::name, run<JudySet>});
    }

    std::printf("L3 %.0f MiB, ns/op, median of %zu\n", l3 / (1 << 20), rounds);
    for (Workload workload : workloads)
    {
        const size_t scale = std::bit_ceil(size_t(times_l3 * l3 / (workload.bytes * workload.size)) + 1);
        workload.capacity *= scale;
        workload.size *= scale;

        // keys that are present, in random order
        std::vector<size_t> queries(std::min(workload.size, size_t(1) << 23));
        for (size_t i = 0; i < queries.size(); ++i)
            queries[i] = workload.key(size_t((unsigned __int128)(i * 0x9E3779B97F4A7C15ULL) * workload.size >> 64));

        std::vector<std::vector<Row>> rows(containers.size());
        size_t expected = 0;
        for (size_t round = 0; round < rounds; ++round)
        {
            for (size_t c = 0; c < containers.size(); ++c)
            {
                size_t checksum;
                rows[c].push_back(containers[c].run(workload, queries, checksum));
                if (!round && !c)
                    expected = checksum;
                if (checksum != expected)
                {
                    std::printf("%s returned wrong results\n", containers[c].name);
                    return 1;
                }
            }
        }

        std::printf("\n%s, %zu elements\n", workload.name, workload.size);
        std::printf("%-14s %7s %7s %7s %7s %7s %7s %7s %8s %7s\n", "", "insert", "get", "next", "prev", "scan", "erase", "B/elem", "MiB", "x L3");
        for (size_t c = 0; c < containers.size(); ++c)
        {
            Row median;
            for (size_t column = 0; column < median.size(); ++column)
            {
                std::vector<double> values;
                for (const Row &row : rows[c])
                    values.push_back(row[column]);
                std::sort(values.begin(), values.end());
                median[column] = values[values.size() / 2];
            }
            std::printf("%-14s", containers[c].name);
            for (size_t column = 0; column < 6; ++column)
                std::printf(" %7.1f", median[column]);
            std::printf(" %7.1f %8.0f %7.2f\n", median[6] / workload.size, median[6] / (1 << 20), median[6] / l3);
        }
        std::fflush(stdout);
    }
}
