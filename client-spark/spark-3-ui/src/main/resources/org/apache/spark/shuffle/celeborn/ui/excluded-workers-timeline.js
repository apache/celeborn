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

/* global vis */

// Written for both vis.js 4.21 (Spark 3.0 to 3.3) and vis-timeline 7 (Spark 3.4 and later).
function drawCelebornExcludedWorkers(data) {
  var graphContainer = document.getElementById("celeborn-excluded-workers-graph");
  if (graphContainer.offsetParent !== null) {
    drawCelebornExcludedWorkersTimeline(data);
    return;
  }
  // vis.js cannot size the charts inside a collapsed section, so they are drawn on first expand.
  var observer = new MutationObserver(function () {
    if (graphContainer.offsetParent !== null) {
      observer.disconnect();
      drawCelebornExcludedWorkersTimeline(data);
    }
  });
  observer.observe(
    graphContainer.closest(".collapsible-table"), {attributes: true, attributeFilter: ["class"]});
}

function drawCelebornExcludedWorkersTimeline(data) {
  // Indexes into the counts, and the group ids of the chart.
  var EXCLUDED = 0;
  var SHUTTING = 1;
  var GROUPS = ["excluded", "shutting"];

  var states = [{time: data.start, counts: [0, 0]}].concat(data.changes.map(function (change) {
    return {time: change.time, counts: [change.excluded, change.shutting]};
  }));

  // Each count holds until the next change, so the line steps instead of interpolating.
  var points = [];
  var maxCount = 0;
  states.forEach(function (state, i) {
    [EXCLUDED, SHUTTING].forEach(function (group) {
      if (i > 0) {
        points.push({x: state.time - 1, y: states[i - 1].counts[group], group: GROUPS[group]});
      }
      points.push({x: state.time, y: state.counts[group], group: GROUPS[group]});
      maxCount = Math.max(maxCount, state.counts[group]);
    });
  });
  var last = states[states.length - 1];
  [EXCLUDED, SHUTTING].forEach(function (group) {
    points.push({x: data.end, y: last.counts[group], group: GROUPS[group]});
  });

  var start = new Date(data.start);
  var end = new Date(data.end);
  var windowOptions = {
    start: start,
    end: end,
    min: start,
    max: end,
    zoomKey: "ctrlKey",
    moveable: true,
    zoomable: true,
    showCurrentTime: false,
    moment: function (date) {
      return vis.moment(date).utc();
    }
  };

  // The shuffles below share the time axis of the chart, so only the lower one is labelled.
  var hasShuffles = data.shuffles.length > 0;
  var graphContainer = document.getElementById("celeborn-excluded-workers-graph");
  var graph = new vis.Graph2d(
    graphContainer,
    new vis.DataSet(points),
    new vis.DataSet([
      {id: GROUPS[EXCLUDED], content: "Excluded workers"},
      {id: GROUPS[SHUTTING], content: "Shutting down workers"}
    ]),
    Object.assign({
      height: "220px",
      style: "line",
      interpolation: false,
      drawPoints: false,
      shaded: false,
      showMajorLabels: !hasShuffles,
      showMinorLabels: !hasShuffles,
      legend: {enabled: true, left: {position: "top-left"}},
      dataAxis: {
        left: {
          range: {min: 0, max: maxCount + 1},
          title: {text: "Workers"},
          format: function (value) {
            return Math.round(value) === value ? String(value) : "";
          }
        }
      }
    }, windowOptions));

  var timelines = [graph];
  var shufflesContainer = document.getElementById("celeborn-excluded-workers-shuffles");
  if (hasShuffles) {
    // Lines the shuffles up with the chart, whose time axis starts right of the count axis.
    var alignShuffles = function () {
      var plot = graphContainer.querySelector(".vis-panel.vis-center");
      if (plot && plot.offsetLeft > 0) {
        shufflesContainer.style.marginLeft = plot.offsetLeft + "px";
      }
    };
    alignShuffles();
    graph.on("changed", alignShuffles);
    var shuffles = new vis.Timeline(
      shufflesContainer,
      new vis.DataSet(data.shuffles.map(function (shuffle) {
        return {
          id: shuffle.id,
          content: shuffle.content,
          title: shuffle.title,
          start: new Date(shuffle.start),
          end: new Date(shuffle.end === null ? data.end : shuffle.end),
          className: shuffle.dataLost ? "celeborn-shuffle-lost" :
            (shuffle.end === null ? "celeborn-shuffle-uncommitted" : "celeborn-shuffle")
        };
      })),
      Object.assign({
        stack: true,
        selectable: false,
        maxHeight: "240px",
        verticalScroll: true,
        margin: {item: {horizontal: 0, vertical: 2}}
      }, windowOptions));
    timelines.push(shuffles);
  } else {
    shufflesContainer.style.display = "none";
  }
  timelines.forEach(function (source) {
    var follow = function (props) {
      if (props.byUser) {
        timelines.forEach(function (target) {
          if (target !== source) {
            target.setWindow(props.start, props.end, {animation: false});
          }
        });
      }
    };
    source.on("rangechange", follow);
    source.on("rangechanged", function (props) {
      follow(props);
      // vis.js 4 leaves the time axis of Graph2d at the previous window until the next redraw.
      timelines.forEach(function (timeline) {
        timeline.redraw();
      });
    });
  });

  function stateAt(time) {
    var found = null;
    for (var i = 0; i < states.length && states[i].time <= time; i++) {
      found = i;
    }
    return found;
  }

  function describe(index) {
    var state = states[index];
    return "<div><strong>Since " + vis.moment(state.time).utc().format("YYYY-MM-DD HH:mm:ss") +
      " UTC</strong></div>" +
      "<div>Excluded: " + state.counts[EXCLUDED] +
      " | Shutting down: " + state.counts[SHUTTING] + "</div>";
  }

  var tooltip = document.getElementById("celeborn-excluded-workers-tooltip");
  var shownIndex = null;
  graphContainer.addEventListener("mousemove", function (event) {
    var index = stateAt(graph.getEventProperties(event).time.getTime());
    if (index === null) {
      tooltip.style.display = "none";
      shownIndex = null;
      return;
    }
    if (index !== shownIndex) {
      tooltip.innerHTML = describe(index);
      shownIndex = index;
    }
    var bounds = graphContainer.getBoundingClientRect();
    var x = event.clientX - bounds.left;
    tooltip.style.display = "block";
    tooltip.style.top = (event.clientY - bounds.top + 16) + "px";
    tooltip.style.left = (x > bounds.width / 2 ? x - tooltip.offsetWidth - 16 : x + 16) + "px";
  });
  graphContainer.addEventListener("mouseleave", function () {
    tooltip.style.display = "none";
  });
}
