package com.autocall.util

object PhoneNumberExtractor {

    /**
     * Matches phone numbers with negative lookahead/lookbehind for digits.
     * This prevents matching a 7-digit sequence that is part of a longer number
     * (e.g. won't match "1234567" inside "12345678901234").
     *
     * Supports:
     *  - Spanish mobile/landline: 612345678, 612 345 678, 612-345-678
     *  - International: +34 612345678, +1 (555) 123-4567
     *  - With parentheses area codes: (91) 234 5678
     */
    private val PATTERN = Regex(
        """(?<!\d)""" +
        """(\+\d{1,3}[-\s.]?)?""" +
        """(\(?\d{1,4}\)?[-\s.]?)?""" +
        """\d{2,4}[-\s.]?\d{2,4}([-\s.]?\d{2,4})?([-\s.]?\d{2,4})?""" +
        """(?!\d)"""
    )

    fun extractAll(text: String): List<String> {
        return PATTERN.findAll(text)
            .map { it.value.replace(Regex("[^0-9+]"), "") }
            .filter { it.replace("+", "").length >= 7 }
            .distinct()
            .sortedByDescending { it.replace("+", "").length }
            .toList()
    }
}
