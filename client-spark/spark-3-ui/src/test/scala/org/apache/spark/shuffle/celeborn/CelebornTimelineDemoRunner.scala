package org.apache.spark.shuffle.celeborn

import org.junit.Test

/** Temporary: starts the demo History Server from the test classpath. */
class CelebornTimelineDemoRunner {
  @Test
  def run(): Unit = org.apache.spark.deploy.history.CelebornTimelineDemo.main(Array.empty)
}
