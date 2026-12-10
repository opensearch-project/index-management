/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.rollup.model

import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.index.seqno.SequenceNumbers
import org.opensearch.indexmanagement.common.model.dimension.Dimension
import org.opensearch.indexmanagement.indexstatemanagement.util.XCONTENT_WITHOUT_TYPE
import org.opensearch.indexmanagement.opensearchapi.parseWithType
import org.opensearch.indexmanagement.rollup.model.metric.Metric
import org.opensearch.indexmanagement.rollup.randomAverage
import org.opensearch.indexmanagement.rollup.randomCardinality
import org.opensearch.indexmanagement.rollup.randomDateHistogram
import org.opensearch.indexmanagement.rollup.randomHistogram
import org.opensearch.indexmanagement.rollup.randomISMRollup
import org.opensearch.indexmanagement.rollup.randomMax
import org.opensearch.indexmanagement.rollup.randomMin
import org.opensearch.indexmanagement.rollup.randomRollup
import org.opensearch.indexmanagement.rollup.randomRollupMetrics
import org.opensearch.indexmanagement.rollup.randomSettings
import org.opensearch.indexmanagement.rollup.randomSum
import org.opensearch.indexmanagement.rollup.randomTerms
import org.opensearch.indexmanagement.rollup.randomValueCount
import org.opensearch.indexmanagement.rollup.toJsonString
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule
import org.opensearch.test.OpenSearchTestCase
import java.time.Instant
import java.time.temporal.ChronoUnit
import kotlin.test.assertFailsWith

class XContentTests : OpenSearchTestCase() {
    fun `test invalid dimension parsing`() {
        assertFailsWith(IllegalArgumentException::class, "Invalid dimension type [invalid_dimension] found in dimensions") {
            Dimension.parse(parser("{\"invalid_dimension\":{}}"))
        }
    }

    fun `test date histogram dimension parsing`() {
        val dateHistogram = randomDateHistogram()
        val dateHistogramString = dateHistogram.toJsonString()
        val parsedDateHistogram = Dimension.parse(parser(dateHistogramString))
        assertEquals("Round tripping Date Histogram doesn't work", dateHistogram, parsedDateHistogram)
    }

    fun `test histogram dimension parsing`() {
        val histogram = randomHistogram()
        val histogramString = histogram.toJsonString()
        val parsedHistogram = Dimension.parse(parser(histogramString))
        assertEquals("Round tripping Histogram doesn't work", histogram, parsedHistogram)
    }

    fun `test terms dimension parsing`() {
        val terms = randomTerms()
        val termsString = terms.toJsonString()
        val parsedTerms = Dimension.parse(parser(termsString))
        assertEquals("Round tripping Terms doesn't work", terms, parsedTerms)
    }

    fun `test invalid metric parsing`() {
        assertFailsWith(IllegalArgumentException::class, "Invalid metric type: [invalid_metric] found in rollup metrics") {
            Metric.parse(parser("{\"invalid_metric\":{}}"))
        }
    }

    fun `test average metric parsing`() {
        val avg = randomAverage()
        val avgString = avg.toJsonString()
        val parsedAvg = Metric.parse(parser(avgString))
        assertEquals("Round tripping Avg doesn't work", avg, parsedAvg)
    }

    fun `test max metric parsing`() {
        val max = randomMax()
        val maxString = max.toJsonString()
        val parsedMax = Metric.parse(parser(maxString))
        assertEquals("Round tripping Max doesn't work", max, parsedMax)
    }

    fun `test min metric parsing`() {
        val min = randomMin()
        val minString = min.toJsonString()
        val parsedMin = Metric.parse(parser(minString))
        assertEquals("Round tripping Min doesn't work", min, parsedMin)
    }

    fun `test sum metric parsing`() {
        val sum = randomSum()
        val sumString = sum.toJsonString()
        val parsedSum = Metric.parse(parser(sumString))
        assertEquals("Round tripping Sum doesn't work", sum, parsedSum)
    }

    fun `test value_count metric parsing`() {
        val valueCount = randomValueCount()
        val valueCountString = valueCount.toJsonString()
        val parsedValueCount = Metric.parse(parser(valueCountString))
        assertEquals("Round tripping ValueCount doesn't work", valueCount, parsedValueCount)
    }

    fun `test cardinality metric parsing`() {
        val cardinality = randomCardinality()
        val cardinalityString = cardinality.toJsonString()
        val parsedCardinality = Metric.parse(parser(cardinalityString))
        assertEquals("Round tripping Cardinality doesn't work", cardinality, parsedCardinality)
    }

    fun `test rollup metrics parsing`() {
        val rollupMetrics = randomRollupMetrics()
        val rollupMetricsString = rollupMetrics.toJsonString()
        val parsedRollupMetrics = RollupMetrics.parse(parser(rollupMetricsString))
        assertEquals("Round tripping RollupMetrics doesn't work", rollupMetrics, parsedRollupMetrics)
    }

    fun `test rollup parsing with type`() {
        val rollup = randomRollup().copy(delay = randomLongBetween(0, 60000000))
        val rollupString = rollup.toJsonString()
        val parser = parserWithType(rollupString)
        val parsedRollup = parser.parseWithType(rollup.id, rollup.seqNo, rollup.primaryTerm, Rollup.Companion::parse)
        // roles are deprecated and not populated in toXContent and parsed as part of parse
        assertEquals("Round tripping Rollup with type doesn't work", rollup.copy(roles = listOf()), parsedRollup)
    }

    fun `test rollup parsing without type`() {
        val rollup = randomRollup().copy(delay = randomLongBetween(0, 60000000))
        val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE)
        val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
        // roles are deprecated and not populated in toXContent and parsed as part of parse
        assertEquals("Round tripping Rollup without type doesn't work", rollup.copy(roles = listOf()), parsedRollup)
    }

    fun `test parsing a new continuous rollup applies the delay to the start time once`() {
        val startTime = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        val delay = randomLongBetween(1, 60000000)
        val rollup =
            randomRollup().copy(
                seqNo = SequenceNumbers.UNASSIGNED_SEQ_NO,
                primaryTerm = SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
                continuous = true,
                delay = delay,
                jobSchedule = IntervalSchedule(startTime, 1, ChronoUnit.MINUTES),
            )
        val parsedRollup = Rollup.parse(parser(rollup.toJsonString(XCONTENT_WITHOUT_TYPE)), rollup.id, rollup.seqNo, rollup.primaryTerm)
        assertEquals(startTime.plusMillis(delay), (parsedRollup.schedule as IntervalSchedule).startTime)
    }

    fun `test parsing a new continuous rollup replaces the schedule delay with the rollup delay`() {
        val startTime = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        val scheduleDelay = randomLongBetween(1, 60000000)
        for (rollupDelay in listOf(null, randomLongBetween(1, 60000000))) {
            val rollup =
                randomRollup().copy(
                    seqNo = SequenceNumbers.UNASSIGNED_SEQ_NO,
                    primaryTerm = SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
                    continuous = true,
                    delay = rollupDelay,
                    jobSchedule = IntervalSchedule(startTime, 1, ChronoUnit.MINUTES),
                )
            val schedule = """"schedule":{"interval":{"start_time":${startTime.toEpochMilli()},"period":1,"unit":"Minutes","schedule_delay":$scheduleDelay}}"""
            val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE).replace(Regex(""""schedule":\{"interval":\{[^}]*\}\}"""), schedule)
            assertTrue("Test input has no schedule delay", rollupString.contains(schedule))
            val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
            assertEquals(startTime.plusMillis(rollupDelay ?: 0), (parsedRollup.schedule as IntervalSchedule).startTime)
        }
    }

    fun `test parsing a new rollup without a schedule start time starts it now`() {
        val rollup =
            randomRollup().copy(
                seqNo = SequenceNumbers.UNASSIGNED_SEQ_NO,
                primaryTerm = SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
                continuous = false,
                delay = null,
                jobSchedule = IntervalSchedule(Instant.now(), 1, ChronoUnit.MINUTES),
            )
        val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE).replace(Regex(""""start_time":\d+,?"""), "")
        assertFalse("Test input still has a schedule start time", rollupString.contains("start_time"))
        val before = Instant.now()
        val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
        val after = Instant.now()
        val startTime = requireNotNull((parsedRollup.schedule as IntervalSchedule).startTime)
        assertFalse(startTime.isBefore(before))
        assertFalse(startTime.isAfter(after))
    }

    fun `test rollup parsing with target index settings`() {
        val rollup = randomRollup().copy(delay = randomLongBetween(0, 60000000), targetIndexSettings = randomSettings())
        val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE)
        val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
        // roles are deprecated and not populated in toXContent and parsed as part of parse
        assertEquals("Round tripping Rollup with target index settings doesn't work", rollup.copy(roles = listOf()), parsedRollup)
    }

    fun `test rollup parsing with routing field`() {
        val terms = randomTerms()
        val dimensions = listOf(randomDateHistogram(), terms)
        val rollup = randomRollup().copy(
            delay = randomLongBetween(0, 60000000),
            dimensions = dimensions,
            routingField = terms.sourceField,
        )
        val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE)
        val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
        assertEquals("Round tripping Rollup with routing field doesn't work", rollup.copy(roles = listOf()), parsedRollup)
        assertEquals(terms.sourceField, parsedRollup.routingField)
    }

    fun `test rollup parsing without routing field`() {
        val rollup = randomRollup().copy(delay = randomLongBetween(0, 60000000), routingField = null)
        val rollupString = rollup.toJsonString(XCONTENT_WITHOUT_TYPE)
        val parsedRollup = Rollup.parse(parser(rollupString), rollup.id, rollup.seqNo, rollup.primaryTerm)
        assertEquals("Round tripping Rollup without routing field doesn't work", rollup.copy(roles = listOf()), parsedRollup)
        assertNull(parsedRollup.routingField)
    }

    fun `test ism rollup parsing`() {
        val ismRollup = randomISMRollup()
        val ismRollupString = ismRollup.toJsonString()
        val parsedISMRollup = ISMRollup.parse(parser(ismRollupString))
        assertEquals("Round tripping ISMRollup doesn't work", ismRollup, parsedISMRollup)
    }

    fun `test ism rollup parsing with target index settings`() {
        val ismRollup = randomISMRollup().copy(targetIndexSettings = randomSettings())
        val ismRollupString = ismRollup.toJsonString()
        val parsedISMRollup = ISMRollup.parse(parser(ismRollupString))
        assertEquals("Round tripping ISMRollup with target index settings doesn't work", ismRollup, parsedISMRollup)
    }

    private fun parser(xc: String): XContentParser {
        val parser = XContentType.JSON.xContent().createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, xc)
        parser.nextToken()
        return parser
    }

    private fun parserWithType(xc: String): XContentParser = XContentType.JSON.xContent().createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, xc)
}
