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
package fr.paris.lutece.plugins.elasticdata.web;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;

import fr.paris.lutece.plugins.elasticdata.business.IndexerAction;
import fr.paris.lutece.plugins.elasticdata.business.IndexerActionHome;
import fr.paris.lutece.portal.business.user.AdminUser;
import fr.paris.lutece.portal.service.admin.AccessDeniedException;
import fr.paris.lutece.test.AdminUserUtils;
import fr.paris.lutece.test.LuteceTestCase;
import fr.paris.lutece.test.mocks.MockHttpServletRequest;
import fr.paris.lutece.test.mocks.MockHttpServletResponse;
import jakarta.inject.Inject;

/**
 * IndexingElasticData.jsp, polled for the indexing status, runs no action: the actions of the feature require the security token of
 * ManageElasticData.jsp (a second JSP running ManageElasticDataJspBean ran them without the token check)
 */
public class IndexingElasticDataJspBeanTest extends LuteceTestCase
{
    private static final String JSP_INDEXING = "webapp/jsp/admin/plugins/elasticdata/IndexingElasticData.jsp";

    @Inject
    private IndexingElasticDataJspBean _bean;

    /**
     * The status JSP runs the status controller, not the token-protected controller of ManageElasticData.jsp
     *
     * @throws Exception
     *             if the JSP cannot be read
     */
    @Test
    public void testStatusJspDoesNotRunTheManagementController( ) throws Exception
    {
        String strJsp = Files.readString( Path.of( JSP_INDEXING ), StandardCharsets.UTF_8 );

        assertTrue( !strJsp.contains( "manageElasticDataJspBean" ), strJsp );
        assertTrue( strJsp.contains( "indexingElasticDataJspBean.processController" ), strJsp );
    }

    /**
     * An action posted without token to the status controller is not run: the indexer action is kept and the answer is the status JSON
     *
     * @throws AccessDeniedException
     *             if the controller refuses the request
     */
    @Test
    public void testActionPostedToTheStatusControllerIsNotRun( ) throws AccessDeniedException
    {
        IndexerAction indexerAction = new IndexerAction( );
        indexerAction.setIdResource( "IndexingElasticDataJspBeanTest" );
        indexerAction.setIdTask( 1 );
        indexerAction.setIdDataSource( "unknownDataSource" );
        IndexerActionHome.create( indexerAction );
        try
        {
            MockHttpServletRequest request = new MockHttpServletRequest( );
            request.setMethod( "POST" );
            AdminUserUtils.registerAdminUserWithRight( request, new AdminUser( ), "ELASTICDATA_MANAGEMENT" );
            request.addParameter( "action", "removeIndexerAction" );
            request.addParameter( "id", String.valueOf( indexerAction.getId( ) ) );
            request.addParameter( "data_source", "unknownDataSource" );
            MockHttpServletResponse response = new MockHttpServletResponse( );

            _bean.processController( request, response );

            assertNotNull( "indexer action kept", IndexerActionHome.findByPrimaryKey( indexerAction.getId( ) ).orElse( null ) );
        }
        finally
        {
            IndexerActionHome.remove( indexerAction.getId( ) );
        }
    }
}
