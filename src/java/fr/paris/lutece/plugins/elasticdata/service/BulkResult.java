/*
 * Copyright (c) 2002-2021, City of Paris
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 *  1. Redistributions of source code must retain the above copyright notice
 *     and the following disclaimer.
 *
 *  2. Redistributions in binary form must reproduce the above copyright notice
 *     and the following disclaimer in the documentation and/or other materials
 *     provided with the distribution.
 *
 *  3. Neither the name of 'Mairie de Paris' nor 'Lutece' nor the names of its
 *     contributors may be used to endorse or promote products derived from
 *     this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDERS OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 * License 1.0
 */
package fr.paris.lutece.plugins.elasticdata.service;

import java.util.HashSet;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import fr.paris.lutece.plugins.elasticdata.business.DataSource;
import fr.paris.lutece.portal.service.util.RepeatedErrorLog;

/**
 * The answer of Elasticsearch to a bulk request: its status is 200 even when some documents are refused, each document has its own status
 */
final class BulkResult
{
    private static final Logger LOGGER = LogManager.getLogger( );
    private static final RepeatedErrorLog REPEATED_ERRORS = new RepeatedErrorLog( LOGGER );
    private static final int STATUS_ERROR = 300;
    private static final int STATUS_BAD_REQUEST = 400;
    private static final String ERROR_INDEX_CLOSED = "index_closed_exception";

    private final Set<String> _setRefusedDocuments = new HashSet<>( );
    private String _strFirstError = StringUtils.EMPTY;
    private boolean _bTemporary;

    /**
     * Private constructor, see {@link #read(String)}
     */
    private BulkResult( )
    {
    }

    /**
     * Reads the answer
     *
     * @param strResponse
     *            the JSON answer
     * @return the result, without any refused document when the answer has no detail
     */
    static BulkResult read( String strResponse )
    {
        BulkResult result = new BulkResult( );
        LOGGER.debug( "Answer to the bulk request: {} characters", ( ) -> StringUtils.length( strResponse ) );
        if ( StringUtils.isBlank( strResponse ) )
        {
            return result;
        }
        try
        {
            JSONObject json = new JSONObject( strResponse );
            JSONArray items = json.optBoolean( "errors" ) ? json.optJSONArray( "items" ) : null;
            for ( int i = 0; items != null && i < items.length( ); i++ )
            {
                JSONObject item = items.getJSONObject( i );
                for ( String strOperation : item.keySet( ) )
                {
                    result.add( item.getJSONObject( strOperation ) );
                }
            }
        }
        catch( JSONException e )
        {
            // the message of the exception may quote the answer
            REPEATED_ERRORS.warnWithoutException( "elasticdata.unreadable",
                    "The answer of Elasticsearch to a bulk request is not readable, the refused documents are not known", e );
        }
        return result;
    }

    /**
     * Keeps a document if it is refused
     *
     * @param document
     *            the answer about one document of the request
     */
    private void add( JSONObject document )
    {
        int nStatus = document.optInt( "status" );
        if ( nStatus < STATUS_ERROR )
        {
            return;
        }
        _setRefusedDocuments.add( document.optString( "_id" ) );
        JSONObject error = document.optJSONObject( "error" );
        String strType = error != null ? error.optString( "type" ) : StringUtils.EMPTY;
        // only the content of a document is refused for good: the index, the account and the load of the server can be repaired
        _bTemporary |= nStatus != STATUS_BAD_REQUEST || ERROR_INDEX_CLOSED.equals( strType );
        if ( _strFirstError.isEmpty( ) )
        {
            // not the reason of the error: it may quote the value refused
            _strFirstError = "status " + nStatus + ( strType.isEmpty( ) ? StringUtils.EMPTY : ", " + strType );
        }
    }

    /**
     * @return the identifiers of the refused documents
     */
    Set<String> getRefusedDocuments( )
    {
        return _setRefusedDocuments;
    }

    /**
     * @return true if a document is refused for another reason than its content (server overloaded, index blocked, missing right): it may be taken later
     */
    boolean isTemporary( )
    {
        return _bTemporary;
    }

    /**
     * Logs the refused documents, counted by data source and first error
     *
     * @param dataSource
     *            the data source
     */
    void logRefusals( DataSource dataSource )
    {
        if ( !_setRefusedDocuments.isEmpty( ) )
        {
            REPEATED_ERRORS.warnWithoutException( "elasticdata.refused." + dataSource.getId( ) + '.' + _strFirstError,
                    "Elasticsearch refused " + _setRefusedDocuments.size( ) + " document(s) of the data source '" + dataSource.getId( )
                            + "', they are not in the index (first error: " + _strFirstError + ")",
                    new IllegalStateException( _strFirstError ) );
            LOGGER.debug( "Documents refused by Elasticsearch: {}", _setRefusedDocuments );
        }
    }
}
