// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <usearch/index_dense.hpp>
#include <array>
#include <cassert>
#include <iostream>
#include <thread>
#include <vector>

using namespace unum::usearch;
using matches_t = std::array<std::pair<std::uint64_t, float>, 5>;
using vector_t = std::array<float, 16>;

matches_t search(index_dense_t const& index, vector_t const& query, std::size_t expansion) {
    auto result = index.filtered_search_with_expansion(
        query.data(), 5, [](std::uint64_t key) { return key % 2 == 0; }, expansion);
    result.error.raise();
    std::array<std::uint64_t, 5> keys;
    std::array<float, 5> distances;
    assert(result.dump_to(keys.data(), distances.data()) == 5);
    matches_t matches;
    for (std::size_t i = 0; i < 5; ++i)
        matches[i] = {keys[i], distances[i]};
    return matches;
}

int main() {
    std::uint64_t seed = 123456789;
    std::vector<vector_t> vectors(264);
    for (auto& vector : vectors)
        for (auto& value : vector) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            value = (static_cast<double>(static_cast<std::uint32_t>(seed)) / UINT32_MAX * 2.0 - 1.0);
        }
    constexpr std::array<std::size_t, 4> expansions = {1, 64, 256, 65536};
    for (auto kind : {scalar_kind_t::f32_k, scalar_kind_t::f16_k, scalar_kind_t::bf16_k, scalar_kind_t::i8_k}) {
        auto make = [&] {
            index_dense_t index = index_dense_t::make(metric_punned_t(16, metric_kind_t::cos_k, kind),
                                                     index_dense_config_t(16, 128, 64));
            // Force eight callers to share only two independent scratch contexts.
            index.reserve(index_limits_t(256, 2));
            return index;
        };
        auto built = make();
        for (std::size_t key = 0; key < 256; ++key)
            built.add(key, vectors[key].data()).error.raise();
        std::vector<byte_t> bytes(built.serialized_length());
        built.save(memory_mapped_file_t(bytes.data(), bytes.size())).error.raise();
        auto loaded = make();
        auto viewed = make();
        loaded.load(memory_mapped_file_t(bytes.data(), bytes.size())).error.raise();
        viewed.view(memory_mapped_file_t(bytes.data(), bytes.size())).error.raise();
        {
            auto empty = loaded.filtered_search_with_expansion(
                vectors[256].data(), 5, [](std::uint64_t) { return false; }, 1);
            empty.error.raise();
            std::array<std::uint64_t, 5> empty_keys;
            std::array<float, 5> empty_distances;
            assert(empty.dump_to(empty_keys.data(), empty_distances.data()) == 0);
        }

        std::array<std::array<matches_t, 4>, 8> expected;
        for (std::size_t query = 0; query < 8; ++query)
            for (std::size_t ef = 0; ef < 4; ++ef) {
                expected[query][ef] = search(built, vectors[256 + query], expansions[ef]);
                assert(search(loaded, vectors[256 + query], expansions[ef]) == expected[query][ef]);
                assert(search(viewed, vectors[256 + query], expansions[ef]) == expected[query][ef]);
            }
        std::vector<std::thread> workers;
        for (std::size_t worker = 0; worker < 8; ++worker)
            workers.emplace_back([&, worker] {
                for (std::size_t round = 0; round < 100; ++round) {
                    auto query = (worker + round) % 8;
                    auto ef = (worker + round) % 4;
                    assert(search(loaded, vectors[256 + query], expansions[ef]) == expected[query][ef]);
                    assert(search(viewed, vectors[256 + query], expansions[ef]) == expected[query][ef]);
                }
            });
        for (auto& worker : workers)
            worker.join();
        assert(loaded.expansion_search() == 64 && viewed.expansion_search() == 64);
    }
    std::cout << "load/view concurrency: all scalar kinds, 8 callers / 2 contexts passed\n";
}
