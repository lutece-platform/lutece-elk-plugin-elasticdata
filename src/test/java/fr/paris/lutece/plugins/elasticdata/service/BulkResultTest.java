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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;

import org.junit.jupiter.api.Test;

/**
 * Reading of the answer of Elasticsearch to a bulk request
 */
public class BulkResultTest
{
    private static BulkResult refusal( int nStatus, String strType )
    {
        return BulkResult.read( "{\"errors\":true,\"items\":[{\"index\":{\"_id\":\"1\",\"status\":201}},{\"index\":{\"_id\":\"2\",\"status\":" + nStatus
                + ",\"error\":{\"type\":\"" + strType + "\"}}}]}" );
    }

    @Test
    public void testContentRefusedForGood( )
    {
        BulkResult result = refusal( 400, "document_parsing_exception" );
        assertEquals( Set.of( "2" ), result.getRefusedDocuments( ) );
        assertFalse( result.isTemporary( ) );
    }

    @Test
    public void testOtherRefusalsMayBeRepaired( )
    {
        assertTrue( refusal( 400, "index_closed_exception" ).isTemporary( ) );
        assertTrue( refusal( 403, "cluster_block_exception" ).isTemporary( ) );
        assertTrue( refusal( 404, "index_not_found_exception" ).isTemporary( ) );
        assertTrue( refusal( 429, "es_rejected_execution_exception" ).isTemporary( ) );
        assertTrue( refusal( 503, "unavailable_shards_exception" ).isTemporary( ) );
    }

    @Test
    public void testNothingRefused( )
    {
        assertTrue( BulkResult.read( "{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"1\",\"status\":201}}]}" ).getRefusedDocuments( ).isEmpty( ) );
        assertTrue( BulkResult.read( "" ).getRefusedDocuments( ).isEmpty( ) );
        assertTrue( BulkResult.read( "not json" ).getRefusedDocuments( ).isEmpty( ) );
    }
}
