package com.autocall.util

import android.content.Context
import android.provider.ContactsContract
import android.provider.ContactsContract.CommonDataKinds.Phone

object ContactLookup {

    fun findNumberByName(ctx: Context, name: String): String? {
        val trimmed = name.trim()
        if (trimmed.length < 2) return null
        return try {
            val contactId = queryContactId(ctx, trimmed) ?: return null
            queryPhoneNumber(ctx, contactId)
        } catch (_: Exception) { null }
    }

    private fun queryContactId(ctx: Context, name: String): Long? {
        val cursor = ctx.contentResolver.query(
            ContactsContract.Contacts.CONTENT_URI,
            arrayOf(ContactsContract.Contacts._ID),
            "${ContactsContract.Contacts.DISPLAY_NAME} LIKE ?",
            arrayOf("%$name%"),
            "${ContactsContract.Contacts.DISPLAY_NAME} ASC"
        ) ?: return null
        return cursor.use { c -> if (c.moveToFirst()) c.getLong(0) else null }
    }

    private fun queryPhoneNumber(ctx: Context, contactId: Long): String? {
        val cursor = ctx.contentResolver.query(
            Phone.CONTENT_URI,
            arrayOf(Phone.NUMBER),
            "${Phone.CONTACT_ID} = ?",
            arrayOf(contactId.toString()),
            null
        ) ?: return null
        return cursor.use { c -> if (c.moveToFirst()) c.getString(0) else null }
    }
}
