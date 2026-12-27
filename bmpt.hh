/* Copyright 2023 Kaliuzhnyi Ilia

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.*/

#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <deque>
#include <cstdlib>
#include <iterator>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

// allocates on Align-byte boundaries, so that a 512-bit bitmap chunk never straddles two cache lines
template <typename T, size_t Align>
struct AlignedAllocator
{
    using value_type = T;
    template <typename U>
    struct rebind { using other = AlignedAllocator<U, Align>; };

    AlignedAllocator() = default;
    template <typename U>
    AlignedAllocator(const AlignedAllocator<U, Align> &) noexcept {}

    T *allocate(size_t n)
    {
        if (n > size_t(-1) / sizeof(T))
            throw std::bad_array_new_length();
        return static_cast<T *>(::operator new(n * sizeof(T), std::align_val_t(Align)));
    }
    void deallocate(T *p, size_t) noexcept { ::operator delete(p, std::align_val_t(Align)); }

    template <typename U>
    bool operator==(const AlignedAllocator<U, Align> &) const noexcept { return true; }
};

// Ordered set of integers in [0, capacity). Every idx passed in must be < capacity.
class BitmapTreeSet
{
public:
    static const size_t BMP_TREE_HEIGHT = 8;
    static const size_t CHUNK_SIZE = 512;
    static const size_t QWORD_BITS = 64;
    static const size_t CHUNK_SIZE_QWORDS = CHUNK_SIZE / QWORD_BITS;
    static const size_t npos = size_t(-1);

    // Forward iterator over the set bits in ascending order. Walks the leaf words directly and
    // only goes back to the tree to skip empty chunks. Setting and unsetting other members does not
    // invalidate it, swapping and moving the set does.
    class const_iterator
    {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = size_t;
        using difference_type = std::ptrdiff_t;
        using pointer = const size_t *;
        using reference = const size_t &;

        const_iterator() = default;
        reference operator*() const { return idx_; }
        const_iterator &operator++()
        {
            size_t word = idx_ / QWORD_BITS;
            if (version_ != set_->version_)
                load();
            bits_ &= bits_ - 1;
            while (!bits_)
            {
                if (word % CHUNK_SIZE_QWORDS == CHUNK_SIZE_QWORDS - 1)
                {
                    idx_ = set_->next(word * QWORD_BITS + QWORD_BITS - 1);
                    if (idx_ != npos)
                        load();
                    return *this;
                }
                bits_ = set_->leaf()[++word];
            }
            idx_ = word * QWORD_BITS + std::countr_zero(bits_);
            return *this;
        }
        const_iterator operator++(int)
        {
            const_iterator retval = *this;
            ++*this;
            return retval;
        }
        bool operator==(const const_iterator &other) const { return idx_ == other.idx_; }

    private:
        friend class BitmapTreeSet;
        // idx is either a member of the set or npos
        const_iterator(const BitmapTreeSet *set, size_t idx) : set_(set), idx_(idx)
        {
            if (idx_ != npos)
                load();
        }
        void load()
        {
            bits_ = set_->leaf()[idx_ / QWORD_BITS] & (npos << (idx_ % QWORD_BITS));
            version_ = set_->version_;
        }

        const BitmapTreeSet *set_ = nullptr;
        size_t idx_ = npos;
        size_t bits_ = 0;    // members of the current word that are >= idx_, as of version_
        size_t version_ = 0;
    };
    using iterator = const_iterator;

    const_iterator begin() const { return const_iterator(this, first()); }
    const_iterator end() const { return const_iterator(this, npos); }
    const_iterator find(size_t idx) const { return const_iterator(this, test(idx) ? idx : npos); }
    // smallest member of the set that is not less than idx, idx may be >= capacity
    const_iterator lower_bound(size_t idx) const
    {
        return const_iterator(this, idx < capacity_ && test(idx) ? idx : next(idx));
    }

    BitmapTreeSet() = default;
    BitmapTreeSet(size_t capacity) : capacity_(capacity)
    {
        if (capacity_ % CHUNK_SIZE)
            std::abort();
        // a bit per element at the leaf level, then a bit per chunk of the level below, up to a single root chunk
        size_t bits = capacity_;
        size_t chunks;
        do
        {
            chunks = bits ? (bits + CHUNK_SIZE - 1) / CHUNK_SIZE : 1;
            tree_map[tree_levels_++].resize(chunks * CHUNK_SIZE_QWORDS);
            bits = chunks;
        } while (chunks > 1);

        // rearrange bitmap tree so root is at the top, easier to think about it this way
        std::reverse(tree_map, tree_map + tree_levels_);
    }
    BitmapTreeSet(const BitmapTreeSet &other) = default;
    BitmapTreeSet &operator=(const BitmapTreeSet &other) = default;
    // moved-from set is empty with zero capacity
    BitmapTreeSet(BitmapTreeSet &&other) noexcept { swap(other); }
    BitmapTreeSet &operator=(BitmapTreeSet &&other) noexcept
    {
        BitmapTreeSet tmp(std::move(other));
        swap(tmp);
        return *this;
    }
    void swap(BitmapTreeSet &other) noexcept
    {
        std::swap(tree_map, other.tree_map);
        std::swap(tree_levels_, other.tree_levels_);
        std::swap(capacity_, other.capacity_);
        std::swap(size_, other.size_);
        std::swap(version_, other.version_);
    }

    bool set(size_t idx)
    {
        // test
        if (!test(idx))
        {
            // set bits tree_map upwards from lowest level
            set_bits(idx);
            ++size_;
            ++version_;
            return true;
        }
        return false;
    }
    bool unset(size_t idx)
    {
        // test
        if (test(idx))
        {
            // clear bits tree_map upwards from lowest level as needed
            clear_bits(idx);
            --size_;
            ++version_;
            return true;
        }
        return false;
    }
    bool test(size_t idx) const
    {
        return test_bit(tree_map[tree_levels_ - 1][idx / QWORD_BITS], idx % QWORD_BITS);
    }
    // number of members of the set in the same chunk as idx that are less than idx
    size_t rank_in_chunk(size_t idx) const
    {
        const size_t *bm = &leaf()[(idx - idx % CHUNK_SIZE) / QWORD_BITS];
        const size_t pos = idx % CHUNK_SIZE;
        size_t retval = std::popcount(bm[pos / QWORD_BITS] & ((1ULL << (pos % QWORD_BITS)) - 1ULL));
        for (size_t i = 0; i < pos / QWORD_BITS; ++i)
            retval += std::popcount(bm[i]);
        return retval;
    }
    // smallest member of the set, npos if empty
    size_t first() const
    {
        if (!capacity_) return npos;
        return test(0) ? 0 : next(0);
    }
    // smallest member of the set greater than idx, npos if none
    size_t next(size_t idx) const
    {
        if (idx >= capacity_ || idx + 1 == capacity_) return npos;

        // Find the first set bit at or after pos in this chunk.
        auto first = [&](size_t level, size_t pos) -> size_t {
            size_t w = pos / QWORD_BITS;
            size_t bits = tree_map[level][w] & (npos << (pos % QWORD_BITS));
            while (!bits) {
                if (w % CHUNK_SIZE_QWORDS == CHUNK_SIZE_QWORDS - 1) return npos;
                bits = tree_map[level][++w];
            }
            return w * QWORD_BITS + std::countr_zero(bits);
        };

        size_t level = tree_levels_ - 1;
        size_t pos = idx + 1;
        size_t hit = first(level, pos);
        size_t limit = capacity_;
        while (hit == npos) {
            if (!level) return npos;
            pos = pos / CHUNK_SIZE + 1;
            limit = (limit - 1) / CHUNK_SIZE + 1;
            if (pos >= limit) return npos;
            hit = first(--level, pos);
        }
        while (level + 1 < tree_levels_)
            hit = first(++level, hit * CHUNK_SIZE);
        return hit;
    }
    // largest member of the set less than idx, npos if none
    size_t prev(size_t idx) const
    {
        if (!idx || idx > capacity_) return npos;

        // Find the last set bit at or before pos in this chunk.
        auto last = [&](size_t level, size_t pos) -> size_t {
            size_t w = pos / QWORD_BITS;
            size_t bits = tree_map[level][w] &
                          (npos >> (QWORD_BITS - 1 - pos % QWORD_BITS));
            while (!bits) {
                if (w % CHUNK_SIZE_QWORDS == 0) return npos;
                bits = tree_map[level][--w];
            }
            return w * QWORD_BITS + std::bit_width(bits) - 1;
        };

        size_t level = tree_levels_ - 1;
        size_t pos = idx - 1;
        size_t hit = last(level, pos);
        while (hit == npos) {
            if (!level || pos < CHUNK_SIZE) return npos;
            pos = pos / CHUNK_SIZE - 1;
            hit = last(--level, pos);
        }
        while (level + 1 < tree_levels_)
            hit = last(++level, hit * CHUNK_SIZE + CHUNK_SIZE - 1);
        return hit;
    }
    // remove all members, capacity stays the same
    void clear()
    {
        for (size_t level = 0; level < tree_levels_; ++level)
            std::fill(tree_map[level].begin(), tree_map[level].end(), 0);
        size_ = 0;
        ++version_;
    }
    // grow capacity, never shrinks. Members stay in the set
    void reserve(size_t capacity)
    {
        if (capacity <= capacity_)
            return;
        BitmapTreeSet grown(capacity);
        if (size_)
            std::copy(tree_map[tree_levels_ - 1].begin(), tree_map[tree_levels_ - 1].end(), grown.tree_map[grown.tree_levels_ - 1].begin());
        for (size_t level = grown.tree_levels_ - 1; level; --level)
        {
            for (size_t chunk = 0; chunk < grown.tree_map[level].size() / CHUNK_SIZE_QWORDS; ++chunk)
            {
                if (!grown.chunk_empty(level, chunk * CHUNK_SIZE))
                    set_bit(grown.tree_map[level - 1][chunk / QWORD_BITS], chunk % QWORD_BITS);
            }
        }
        grown.size_ = size_;
        grown.version_ = version_ + 1;
        swap(grown);
    }

    size_t size() const
    {
        return size_;
    }
    size_t capacity() const
    {
        return capacity_;
    }
    // changes whenever the set does
    size_t version() const
    {
        return version_;
    }

private:
    static void set_bit(size_t &bitmap, size_t pos)
    {
        bitmap |= (1ULL << pos);
    }
    static void clear_bit(size_t &bitmap, size_t pos)
    {
        bitmap &= ~(1ULL << pos);
    }
    static bool test_bit(size_t bitmap, size_t pos)
    {
        return bitmap & (1ULL << pos);
    }

    const size_t *leaf() const { return tree_map[tree_levels_ - 1].data(); }

    // checks whether the chunk that bit idx of the level belongs to has no bits set
    bool chunk_empty(size_t level, size_t idx) const
    {
        const size_t *bm = &tree_map[level][(idx - idx % CHUNK_SIZE) / QWORD_BITS];
        return !(bm[0] | bm[1] | bm[2] | bm[3] | bm[4] | bm[5] | bm[6] | bm[7]);
    }
    // set the leaf bit, and the bits above it for as long as chunks were empty
    void set_bits(size_t idx)
    {
        size_t level = tree_levels_ - 1;
        bool was_empty = chunk_empty(level, idx);
        set_bit(tree_map[level][idx / QWORD_BITS], idx % QWORD_BITS);
        while (was_empty && level)
        {
            --level;
            idx /= CHUNK_SIZE;
            was_empty = chunk_empty(level, idx);
            set_bit(tree_map[level][idx / QWORD_BITS], idx % QWORD_BITS);
        }
    }
    // clear the leaf bit, and the bits above it for as long as chunks become empty
    void clear_bits(size_t idx)
    {
        size_t level = tree_levels_ - 1;
        clear_bit(tree_map[level][idx / QWORD_BITS], idx % QWORD_BITS);
        while (level && chunk_empty(level, idx))
        {
            --level;
            idx /= CHUNK_SIZE;
            clear_bit(tree_map[level][idx / QWORD_BITS], idx % QWORD_BITS);
        }
    }

    // tree bit map, root is at 0, leaves are at tree_levels_ - 1
    std::vector<size_t, AlignedAllocator<size_t, CHUNK_SIZE / __CHAR_BIT__>> tree_map[BMP_TREE_HEIGHT];
    size_t tree_levels_ = 0;
    size_t capacity_ = 0;
    size_t size_ = 0;
    // number of changes, tells iterators that what they remember is out of date
    size_t version_ = 0;
};

// Values of one chunk of BitmapTree, addressed by rank. Values never move, inserting and erasing only
// shift slots:
//   insert 20=A, 40=B, 10=C    elements [A, B, C]    slots [2, 0, 1]
//   erase 20                   elements [-, B, C]    slots [2, 1]       freed_slots [0]
//   insert 30=D                elements [D, B, C]    slots [2, 0, 1]
template <typename T>
struct BitmapTreeChunk
{
    std::vector<short int> freed_slots; // indices of erased elements
    std::vector<short int> slots;       // rank -> index of the element
    std::deque<T> elements;             // only grows, push_back leaves references to elements valid

    size_t size() const { return slots.size(); }
    T &operator[](size_t rank) { return elements[slots[rank]]; }
    const T &operator[](size_t rank) const { return elements[slots[rank]]; }

    template <typename U>
    void emplace(size_t rank, U &&value)
    {
        const bool reuse = !freed_slots.empty();
        const short int slot = reuse ? freed_slots.back() : static_cast<short int>(elements.size());
        slots.insert(slots.begin() + rank, slot);
        try
        {
            if (reuse)
                elements[slot] = std::forward<U>(value);
            else
                elements.push_back(std::forward<U>(value));
        }
        catch (...)
        {
            slots.erase(slots.begin() + rank);
            throw;
        }
        if (reuse)
            freed_slots.pop_back();
    }
    void erase(size_t rank)
    {
        const short int slot = slots[rank];
        freed_slots.push_back(slot);
        slots.erase(slots.begin() + rank);
        // An element in the middle of a deque can not be destroyed. Move it out to release what it owns,
        // the moved-from object stays until the slot is reused or the chunk is gone.
        if constexpr (std::is_nothrow_move_constructible_v<T>)
            [[maybe_unused]] T erased(std::move(elements[slot]));
    }
};

// Ordered map from integers in [0, capacity) to T. Every idx passed in must be < capacity.
// As with std::map, insert does not invalidate any iterators, pointers or references to elements,
// and erase only invalidates those to the erased element. Iterators do not survive swap and move of the map.
template <typename T>
class BitmapTree
{
    template <bool Const>
    class basic_iterator
    {
        using mapped_type = std::conditional_t<Const, const T, T>;

    public:
        // operator* returns a pair by value, hence only an input iterator in terms of C++17
        using iterator_category = std::input_iterator_tag;
        using iterator_concept = std::forward_iterator_tag;
        using value_type = std::pair<size_t, T>;
        using difference_type = std::ptrdiff_t;
        using reference = std::pair<size_t, mapped_type &>;
        struct pointer
        {
            reference ref;
            reference *operator->() { return &ref; }
        };

        basic_iterator() = default;
        reference operator*() const { return reference(*pos_, *value_); }
        pointer operator->() const { return pointer{**this}; }
        basic_iterator &operator++()
        {
            const size_t bucket_idx = *pos_ / CHUNK_SIZE;
            ++pos_;
            if (*pos_ == npos)
                return *this;
            if (*pos_ / CHUNK_SIZE != bucket_idx)
                rank_ = 0;
            else if (version_ == map_->index_.version())
                ++rank_;
            else
                rank_ = map_->index_.rank_in_chunk(*pos_);
            load();
            return *this;
        }
        basic_iterator operator++(int)
        {
            basic_iterator retval = *this;
            ++*this;
            return retval;
        }
        bool operator==(const basic_iterator &other) const { return pos_ == other.pos_; }

    private:
        friend class BitmapTree;
        basic_iterator(const BitmapTree *map, BitmapTreeSet::const_iterator pos) : map_(map), pos_(pos)
        {
            if (*pos_ == npos)
                return;
            rank_ = map_->index_.rank_in_chunk(*pos_);
            load();
        }
        void load()
        {
            value_ = &(*map_->storage[*pos_ / CHUNK_SIZE])[rank_];
            version_ = map_->index_.version();
        }

        const BitmapTree *map_ = nullptr;
        BitmapTreeSet::const_iterator pos_;
        mapped_type *value_ = nullptr;
        size_t rank_ = 0;    // of the element in its chunk, as of version_
        size_t version_ = 0;
    };

public:
    static const size_t CHUNK_SIZE = BitmapTreeSet::CHUNK_SIZE;
    static const size_t npos = BitmapTreeSet::npos;

    // Iterate over {idx, value &} pairs in ascending order of idx
    using iterator = basic_iterator<false>;
    using const_iterator = basic_iterator<true>;

    iterator begin() { return iterator(this, index_.begin()); }
    iterator end() { return iterator(this, index_.end()); }
    const_iterator begin() const { return const_iterator(this, index_.begin()); }
    const_iterator end() const { return const_iterator(this, index_.end()); }
    iterator find(size_t idx) { return iterator(this, index_.find(idx)); }
    const_iterator find(size_t idx) const { return const_iterator(this, index_.find(idx)); }
    // first element with a key that is not less than idx, idx may be >= capacity
    iterator lower_bound(size_t idx) { return iterator(this, index_.lower_bound(idx)); }
    const_iterator lower_bound(size_t idx) const { return const_iterator(this, index_.lower_bound(idx)); }

    BitmapTree() = default;
    BitmapTree(size_t capacity) : index_(capacity), storage(capacity / CHUNK_SIZE) {}
    BitmapTree(const BitmapTree &other) : index_(other.index_), storage(other.storage.size())
    {
        for (size_t i = 0; i < storage.size(); ++i)
        {
            if (other.storage[i])
                storage[i] = std::make_unique<BitmapTreeChunk<T>>(*other.storage[i]);
        }
    }
    BitmapTree(BitmapTree &&other) = default;
    BitmapTree &operator=(BitmapTree other) noexcept
    {
        swap(other);
        return *this;
    }
    void swap(BitmapTree &other) noexcept
    {
        index_.swap(other.index_);
        storage.swap(other.storage);
    }

    bool insert(size_t idx, const T &value)
    {
        return emplace_value(idx, value);
    }
    bool emplace(size_t idx, T &&value)
    {
        return emplace_value(idx, std::move(value));
    }
    bool set(size_t idx, const T &value)
    {
        return assign_value(idx, value);
    }
    bool set(size_t idx, T &&value)
    {
        return assign_value(idx, std::move(value));
    }
    bool erase(size_t idx)
    {
        // test
        if (test(idx))
        {
            // erase value from storage, release the chunk with its last value
            std::unique_ptr<BitmapTreeChunk<T>> &chunk = storage[idx / CHUNK_SIZE];
            if (chunk->size() == 1)
                chunk.reset();
            else
                chunk->erase(index_.rank_in_chunk(idx));
            index_.unset(idx);
            return true;
        }
        return false;
    }
    // returns the iterator to the element after the erased one
    iterator erase(iterator pos)
    {
        const size_t idx = pos->first;
        ++pos;
        erase(idx);
        return pos;
    }
    bool test(size_t idx) const
    {
        return index_.test(idx);
    }
    bool get(size_t idx, T &value) const
    {
        // test
        // copy value out
        if (test(idx))
        {
            value = (*storage[idx / CHUNK_SIZE])[index_.rank_in_chunk(idx)];
            return true;
        }
        return false;
    }
    size_t first() const
    {
        return index_.first();
    }
    size_t next(size_t idx) const
    {
        return index_.next(idx);
    }
    size_t prev(size_t idx) const
    {
        return index_.prev(idx);
    }
    // remove all elements and release their memory, capacity stays the same
    void clear()
    {
        for (std::unique_ptr<BitmapTreeChunk<T>> &chunk : storage)
            chunk.reset();
        index_.clear();
    }
    // grow capacity, never shrinks. Elements stay in place
    void reserve(size_t capacity)
    {
        if (capacity <= index_.capacity())
            return;
        index_.reserve(capacity);
        storage.resize(capacity / CHUNK_SIZE);
    }

    size_t size() const
    {
        return index_.size();
    }
    size_t capacity() const
    {
        return index_.capacity();
    }

private:
    template <typename U>
    bool emplace_value(size_t idx, U &&value)
    {
        // test
        if (!test(idx))
        {
            // insert value into storage, then set the bits
            std::unique_ptr<BitmapTreeChunk<T>> &chunk = storage[idx / CHUNK_SIZE];
            if (!chunk)
                chunk = std::make_unique<BitmapTreeChunk<T>>();
            chunk->emplace(index_.rank_in_chunk(idx), std::forward<U>(value));
            index_.set(idx);
            return true;
        }
        return false;
    }
    template <typename U>
    bool assign_value(size_t idx, U &&value)
    {
        // test
        if (test(idx))
        {
            (*storage[idx / CHUNK_SIZE])[index_.rank_in_chunk(idx)] = std::forward<U>(value);
            return true;
        }
        return false;
    }

    // which elements are present
    BitmapTreeSet index_;
    // idx/CHUNK_SIZE -> chunked element storage, null for empty chunks
    std::vector<std::unique_ptr<BitmapTreeChunk<T>>> storage;
};

template <typename T>
void swap(BitmapTree<T> &lhs, BitmapTree<T> &rhs)
{
    lhs.swap(rhs);
}

// TODO: all this is supposed to be used as primary key/autoincrement value in a database table: bmpt<size_t/*unique*/, Record>, or {bmpt<size_t/*unique*/, Field1>, ... , bmpt<size_t/*unique*/, FieldN>} if columnar
// TODO: in this case, foreign key would be bmpt<size_t/*primary key of foreign table*/, size_t/*primary key of this table> and joins would be just AND of bmpt bit structure on all levels, making it a BITMAP JOIN 
// TODO: autoincrement value would just be found by looking any zero in bmpt bitmap structure, also in NLog512(N) time, keeping it always < size of the table
// TODO: excessive memory usage for bitmap can be actually done using same approach as values - hashmaps to bitmap pieces on all levels of bitmap tree
