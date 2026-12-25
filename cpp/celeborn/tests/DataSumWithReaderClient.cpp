/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cassert>
#include <chrono>
#include <climits>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <thread>

#include <celeborn/client/ShuffleClient.h>
#include <celeborn/network/TransportClient.h>

int main(int argc, char** argv) {
  // Read the configs.
  if (argc != 9 && argc != 11 && argc != 13) {
    std::cerr << "Expected reader arguments, optional local map range, and "
                 "optional worker host and fetch port for the disconnect test"
              << std::endl;
    return 1;
  }
  std::string lifecycleManagerHost = argv[1];
  int lifecycleManagerPort = std::atoi(argv[2]);
  std::string appUniqueId = argv[3];
  int shuffleId = std::atoi(argv[4]);
  int attemptId = std::atoi(argv[5]);
  int numPartitions = std::atoi(argv[6]);
  std::string resultFile = argv[7];
  std::string compressCodec = argv[8];
  const bool readLocalRange = argc >= 11;
  const bool waitForDisconnect = argc == 13;
  const int startMapIndex = readLocalRange ? std::atoi(argv[9]) : 0;
  const int endMapIndex = readLocalRange ? std::atoi(argv[10]) : INT_MAX;
  if (readLocalRange &&
      (numPartitions != 1 || startMapIndex < 0 ||
       startMapIndex >= endMapIndex || endMapIndex == INT_MAX)) {
    std::cerr
        << "Local range reads require one partition and a nonempty map range"
        << std::endl;
    return 1;
  }
  std::cout << "lifecycleManagerHost = " << lifecycleManagerHost
            << ", lifecycleManagerPort = " << lifecycleManagerPort
            << ", appUniqueId = " << appUniqueId
            << ", shuffleId = " << shuffleId << ", attemptId = " << attemptId
            << ", numPartitions = " << numPartitions
            << ", resultFile = " << resultFile << std::endl
            << ", compressCodec = " << compressCodec << std::endl;

  // Create shuffleClient and setup.
  auto conf = std::make_shared<celeborn::conf::CelebornConf>();
  conf->registerProperty(
      celeborn::conf::CelebornConf::kShuffleCompressionCodec, compressCodec);
  if (readLocalRange) {
    conf->registerProperty(
        celeborn::conf::CelebornConf::kClientReadLocalShuffleFileEnabled,
        "true");
  }
  auto clientEndpoint =
      std::make_shared<celeborn::client::ShuffleClientEndpoint>(conf);
  auto shuffleClient = celeborn::client::ShuffleClientImpl::create(
      appUniqueId, conf, *clientEndpoint);
  shuffleClient->setupLifecycleManagerRef(
      lifecycleManagerHost, lifecycleManagerPort);

  std::ofstream output(resultFile, std::ios::binary);
  if (!output) {
    std::cerr << "Could not open result file " << resultFile << std::endl;
    return 1;
  }
  shuffleClient->updateReducerFileGroup(shuffleId);
  for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
    auto inputStream = shuffleClient->readPartition(
        shuffleId, partitionId, attemptId, startMapIndex, endMapIndex);
    if (readLocalRange) {
      uint8_t buffer[4096];
      if (waitForDisconnect) {
        // Hold the reader's pooled fetch connection before signaling the test.
        auto fetchClient = clientEndpoint->clientFactory()->createClient(
            argv[11], std::atoi(argv[12]), partitionId);
        if (inputStream->read(buffer, 0, 1) != 1 ||
            !output.write(reinterpret_cast<const char*>(buffer), 1).flush()) {
          std::cerr << "Failed to signal the first local byte" << std::endl;
          return 1;
        }
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (fetchClient->active() &&
               std::chrono::steady_clock::now() < deadline) {
          std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (fetchClient->active()) {
          std::cerr
              << "Timed out waiting for the Worker to close the fetch connection"
              << std::endl;
          return 1;
        }
      }
      int bytesRead;
      while ((bytesRead = inputStream->read(buffer, 0, sizeof(buffer))) > 0) {
        output.write(reinterpret_cast<const char*>(buffer), bytesRead);
      }
      continue;
    }

    char c;
    long data = 0;
    long sum = 0;
    int dataCnt = 0;
    while (inputStream->read((uint8_t*)&c, 0, 1) > 0) {
      if (c == '-') {
        sum += data;
        data = 0;
        dataCnt++;
        continue;
      }
      if (c == '+') {
        continue;
      }
      assert(c >= '0' && c <= '9');
      data *= 10;
      data += c - '0';
    }
    sum += data;
    std::cout << "partition " << partitionId << " sum result = " << sum
              << ", dataCnt = " << dataCnt << std::endl;
    output << sum << '\n';
  }

  output.close();
  return output ? 0 : 1;
}
