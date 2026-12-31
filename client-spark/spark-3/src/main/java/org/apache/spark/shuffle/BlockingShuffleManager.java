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

package org.apache.spark.shuffle;

/**
 * A copy of the trait of the same name which SPARK-58185 (4.3.0) introduces. Since then, {@code
 * shuffleBlockResolver} is no longer declared by {@link ShuffleManager}, and SparkEnv rejects any
 * {@code spark.shuffle.manager} that is not a {@code BlockingShuffleManager}.
 *
 * <p>The trait does not exist before Spark 4.3, but one Celeborn client jar serves multiple Spark
 * versions, so it is bundled here to let SparkShuffleManager be loaded by all of them. On Spark 4.3
 * and later either this copy or the one of Spark may be loaded, depending on the classpath order,
 * thus the declaration here must be kept identical to that of Spark.
 */
public interface BlockingShuffleManager extends ShuffleManager {

  ShuffleBlockResolver shuffleBlockResolver();
}
