// Randomized test of BitmapTree and BitmapTreeSet against std::map
// g++ -std=c++20 -O1 -g -Wall -Wextra -fsanitize=address,undefined bmpt_test.cc -o bmpt_test && ./bmpt_test

#include "bmpt.hh"

#include <cstdint>
#include <cstdio>
#include <iterator>
#include <map>
#include <memory>
#include <random>
#include <string>

#define CHECK(cond)                                                     \
    do                                                                  \
    {                                                                   \
        if (!(cond))                                                    \
        {                                                               \
            std::printf("%s:%d: failed: %s\n", __FILE__, __LINE__, #cond); \
            std::exit(1);                                               \
        }                                                               \
    } while (0)

using Map = BitmapTree<uint64_t>;
using Set = BitmapTreeSet;
using Model = std::map<size_t, uint64_t>;

static_assert(std::forward_iterator<Set::const_iterator>);
static_assert(std::is_nothrow_move_constructible_v<Map> && std::is_nothrow_move_constructible_v<Set>);
static_assert(std::is_convertible_v<decltype(*std::declval<Map::const_iterator>()), std::pair<size_t, uint64_t>>);

void check_equal(const Map &map, const Set &set, const Model &model)
{
    CHECK(map.size() == model.size() && set.size() == model.size());
    CHECK(map.first() == (model.empty() ? Map::npos : model.begin()->first));
    CHECK(set.first() == map.first());
    auto map_it = map.begin();
    auto set_it = set.begin();
    for (const auto &[idx, value] : model)
    {
        CHECK(map_it != map.end() && set_it != set.end());
        CHECK(map_it->first == idx && map_it->second == value);
        CHECK(*set_it == idx);
        ++map_it;
        set_it++;
    }
    CHECK(map_it == map.end() && set_it == set.end());
}

// random operations on keys in [capacity - span, capacity)
void fuzz(size_t capacity, size_t span, size_t ops)
{
    std::mt19937_64 rnd(capacity ^ span);
    Map map(capacity);
    Set set(capacity);
    Model model;
    for (size_t i = 0; i < ops; ++i)
    {
        size_t idx = capacity - span + rnd() % span;
        if (rnd() % 4 == 0) // chunk boundaries
            idx = idx - idx % Map::CHUNK_SIZE + (rnd() % 2 ? Map::CHUNK_SIZE - 1 : 0);
        const uint64_t value = rnd();
        const bool growing = i * 6 / ops % 2 == 0;
        const size_t op = rnd() % 10;
        if (op < (growing ? 5 : 2))
        {
            const bool inserted = model.emplace(idx, value).second;
            CHECK(map.insert(idx, value) == inserted);
            CHECK(set.set(idx) == inserted);
        }
        else if (op < 7)
        {
            const bool erased = model.erase(idx);
            CHECK(map.erase(idx) == erased);
            CHECK(set.unset(idx) == erased);
        }
        else if (op < 8)
        {
            const auto it = model.find(idx);
            if (it != model.end())
                it->second = value;
            CHECK(map.set(idx, value) == (it != model.end()));
        }

        const auto it = model.find(idx);
        uint64_t found = 0;
        CHECK(map.get(idx, found) == (it != model.end()));
        CHECK(it == model.end() || found == it->second);
        CHECK(set.test(idx) == (it != model.end()));
        const auto upper = model.upper_bound(idx);
        const size_t next = upper == model.end() ? Map::npos : upper->first;
        CHECK(map.next(idx) == next && set.next(idx) == next);
        const auto lower = model.lower_bound(idx);
        const auto map_lower = map.lower_bound(idx);
        CHECK(lower == model.end() ? map_lower == map.end() : map_lower->first == lower->first && map_lower->second == lower->second);
        CHECK(*set.lower_bound(idx) == (lower == model.end() ? Set::npos : lower->first));
        const size_t prev = lower == model.begin() ? Map::npos : std::prev(lower)->first;
        CHECK(map.prev(idx) == prev && set.prev(idx) == prev);
        if (i % (ops / 20) == 0)
            check_equal(map, set, model);
    }
    check_equal(map, set, model);

    for (auto [idx, value] : map)
        value = idx;
    for (auto &[idx, value] : model)
        value = idx;
    check_equal(map, set, model);

    // copies are independent, moved-from objects are empty
    Map map_copy = map;
    Set set_copy = set;
    while (!model.empty())
    {
        const size_t idx = model.begin()->first;
        CHECK(map_copy.erase(idx) && set_copy.unset(idx));
        CHECK(map.test(idx) && set.test(idx));
        model.erase(model.begin());
    }
    check_equal(map_copy, set_copy, model);
    const size_t size = map.size();
    Map map_moved = std::move(map);
    Set set_moved = std::move(set);
    check_equal(map, set, model);
    CHECK(map.capacity() == 0 && map_moved.size() == size && set_moved.size() == size);
    map = map_moved;
    set = std::move(set_moved);
    swap(map, map_copy);
    CHECK(map.size() == 0 && map_copy.size() == size && set.size() == size);
}

// counts live values, so that values left behind by erase are noticed
struct Counted
{
    static inline int live = 0;
    Counted() { ++live; }
    Counted(const Counted &) { ++live; }
    Counted &operator=(const Counted &) = default;
    ~Counted() { --live; }
};

// inserts and erases must not disturb pointers and iterators to other elements
void check_stability(size_t capacity, size_t span, size_t ops)
{
    struct Handle
    {
        std::string *value;
        BitmapTree<std::string>::iterator map_it;
        Set::iterator set_it;
    };
    std::mt19937_64 rnd(capacity ^ span);
    BitmapTree<std::string> map(capacity);
    Set set(capacity);
    std::map<size_t, Handle> model;
    const auto text = [](size_t idx) { return "value of a string that is allocated " + std::to_string(idx); };
    for (size_t i = 0; i < ops; ++i)
    {
        const size_t idx = rnd() % span;
        const bool growing = i * 4 / ops % 2 == 0;
        if (rnd() % 10 < (growing ? 7 : 3))
        {
            if (map.emplace(idx, text(idx)))
            {
                CHECK(set.set(idx));
                const auto it = map.find(idx);
                model.emplace(idx, Handle{&it->second, it, set.find(idx)});
            }
        }
        else if (model.erase(idx))
            CHECK(map.erase(idx) && set.unset(idx));
        CHECK(map.size() == model.size());

        // step from an iterator that is likely to be older than its neighbours
        const auto it = model.lower_bound(rnd() % span);
        if (it != model.end())
        {
            auto map_it = it->second.map_it;
            auto set_it = it->second.set_it;
            CHECK(*set_it == it->first && map_it->first == it->first);
            CHECK(&map_it->second == it->second.value && *it->second.value == text(it->first));
            for (auto next = std::next(it); ++map_it, ++set_it, next != model.end() && rnd() % 4; ++next)
                CHECK(*set_it == next->first && &map_it->second == next->second.value);
        }
    }
    for (const auto &[idx, handle] : model)
    {
        CHECK(handle.map_it == map.find(idx) && &map.find(idx)->second == handle.value);
        CHECK(*handle.value == text(idx));
    }

    // erase while iterating, then insert ahead of the iterator
    for (auto it = map.begin(); it != map.end();)
    {
        const size_t idx = (it++)->first;
        if (idx % 2)
            CHECK(map.erase(idx));
    }
    // erase a range by iterator
    const size_t from = span / 4, to = span / 2;
    for (auto it = map.lower_bound(from); it != map.end() && it->first < to;)
    {
        const size_t next = map.next(it->first);
        it = map.erase(it);
        CHECK(it == map.lower_bound(from) && it == (next == map.npos ? map.end() : map.find(next)));
    }
    CHECK(map.lower_bound(from) == map.lower_bound(to));
    for (const auto &[idx, handle] : model)
    {
        const bool erased = idx % 2 || (idx >= from && idx < to);
        CHECK(map.test(idx) == !erased);
        CHECK(erased || (&map.find(idx)->second == handle.value && *handle.value == text(idx)));
    }

    size_t visited = 0;
    map.clear();
    CHECK(map.emplace(0, ""));
    for (auto it = map.begin(); it != map.end(); ++it, ++visited)
    {
        CHECK(it->first == visited);
        if (visited + 1 < span)
            CHECK(map.emplace(visited + 1, ""));
    }
    CHECK(visited == span);
}

// a constructor that throws leaves the map as it was
struct Throwing
{
    int value;
    Throwing(int v) : value(v) {}
    Throwing(const Throwing &other) : value(other.value)
    {
        if (value < 0)
            throw value;
    }
    Throwing &operator=(const Throwing &) = default;
};

int main()
{
    // the last four do not fill the upper levels of the tree evenly
    for (size_t capacity : {512, 5120, 262144, 1048576, 134217728, 262656, 307200, 134218240, 200000512})
    {
        fuzz(capacity, capacity, 200000);
        fuzz(capacity, capacity < 5000 ? capacity : 5000, 200000);
        std::printf("capacity %zu ok\n", capacity);
    }

    // growing keeps the elements, clearing keeps the capacity
    {
        Map map;
        Set set;
        Model model;
        std::mt19937_64 rnd(1);
        for (size_t capacity : {512, 1024, 262144, 262656, 307200, 134218240})
        {
            map.reserve(capacity);
            set.reserve(capacity);
            CHECK(map.capacity() == capacity && set.capacity() == capacity);
            check_equal(map, set, model);
            for (size_t i = 0; i < 1000; ++i)
            {
                const size_t idx = i ? rnd() % capacity : capacity - 1;
                const bool inserted = model.emplace(idx, i).second;
                CHECK(map.insert(idx, i) == inserted && set.set(idx) == inserted);
            }
            check_equal(map, set, model);
        }
        map.reserve(512);
        CHECK(map.capacity() == 134218240);
        map.clear();
        set.clear();
        check_equal(map, set, Model());
        CHECK(map.capacity() == 134218240 && !map.test(134218239));
        CHECK(map.insert(300000, 1) && set.set(300000));
        check_equal(map, set, Model{{300000, 1}});
    }

    Map empty;
    CHECK(empty.size() == 0 && empty.begin() == empty.end() && empty.first() == Map::npos);
    CHECK(empty.lower_bound(0) == empty.end() && Map(512).lower_bound(512) == Map(512).end());
    CHECK(empty.next(0) == Map::npos && empty.prev(0) == Map::npos);

    check_stability(512, 512, 200000);
    check_stability(5120, 5120, 200000);
    check_stability(134217728, 20000, 200000);

    // erase releases what the value owns at once, although its slot stays
    {
        BitmapTree<std::shared_ptr<int>> owners(512);
        const auto shared = std::make_shared<int>(1);
        for (size_t i = 0; i < 10; ++i)
            CHECK(owners.insert(i, shared));
        CHECK(owners.erase(4) && shared.use_count() == 10);
        CHECK(owners.insert(400, shared) && shared.use_count() == 11);
        BitmapTree<std::shared_ptr<int>> copy = owners;
        CHECK(shared.use_count() == 21 && copy.find(400)->second == shared);
        copy.clear();
        CHECK(shared.use_count() == 11);
    }

    BitmapTree<Throwing> throwing(512);
    for (int i = 0; i < 100; ++i)
    {
        CHECK(throwing.insert(511 - i, i));
        try
        {
            throwing.insert(i, -1);
            CHECK(false);
        }
        catch (int)
        {
        }
        CHECK(throwing.size() == size_t(i + 1) && !throwing.test(i) && throwing.begin()->second.value == i);
    }

    struct alignas(128) Aligned { size_t value; };
    BitmapTree<Aligned> aligned(1024);
    for (size_t i = 0; i < 1024; ++i)
        CHECK(aligned.insert(i * 389 % 1024, Aligned{i * 389 % 1024}));
    for (auto [idx, value] : aligned)
        CHECK(value.value == idx && reinterpret_cast<uintptr_t>(&value) % 128 == 0);

    BitmapTree<std::unique_ptr<int>> pointers(1024);
    CHECK(pointers.emplace(700, std::make_unique<int>(1)));
    CHECK(pointers.set(700, std::make_unique<int>(2)));
    CHECK(*pointers.begin()->second == 2);

    {
        BitmapTree<Counted> counted(1024);
        for (size_t i = 0; i < 1024; ++i)
            CHECK(counted.insert(i, Counted()));
        CHECK(Counted::live == 1024);
        for (size_t i = 0; i < 1024; ++i)
            CHECK(counted.erase(i));
        CHECK(Counted::live == 0);
        CHECK(counted.insert(1, Counted()) && counted.insert(1000, Counted()));
        counted.clear();
        CHECK(Counted::live == 0);
    }
    std::printf("all ok\n");
}
