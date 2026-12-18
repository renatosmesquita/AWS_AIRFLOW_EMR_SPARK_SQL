Para pegar essas chaves (as famosas Access Key e Secret Access Key), você precisa acessar o console da AWS. O local correto e mais seguro para gerá-las é dentro do serviço IAM (Identity and Access Management).

Aqui está o passo a passo direto para você conseguir as suas chaves:

Passo 1: Ir para o painel do IAM
Faça login no Console da AWS.

Na barra de pesquisa no topo da página, digite IAM e clique no primeiro resultado.

No menu lateral esquerdo, clique em Users (Usuários).

Clique em cima do nome do seu usuário (garanta que o seu usuário tenha permissões de Administrador ou políticas para gerenciar o EMR e S3).

Passo 2: Gerar as Chaves de Acesso
Dentro da página do seu usuário, clique na aba Security credentials (Credenciais de segurança).

Role a página um pouco para baixo até encontrar a seção Access keys.

Clique no botão Create access key (Criar chave de acesso).

Passo 3: Escolher o Caso de Uso
A AWS vai te perguntar qual é o seu caso de uso. Como vamos usar no Airflow fora da AWS, selecione a opção Command Line Interface (CLI) ou Application running outside AWS.

Marque a caixinha de confirmação no final da página informando que você entende os riscos de segurança e clique em Next (Próximo).

(Opcional) Defina uma tag de descrição para sua chave (ex: Chave-Airflow-Lab) e clique em Create access key.

Passo 4: Guardar as Chaves (Momento Crítico! ⚠️)
Esta é a tela mais importante de todo o processo, pois é a única vez que a AWS vai te mostrar a chave secreta.

Você verá uma tabela com duas colunas principais:

Access key: Uma sequência de letras maiúsculas que começa com AKIA... (Esta é a sua chave pública).

Secret access key: Uma sequência maior de letras e símbolos que fica escondida por asteriscos. Clique em Show para visualizá-la.

Copie as duas imediatamente e cole nos respectivos campos lá na tela de conexões do Airflow que deixamos aberta.

Dica: Clique no botão Download .csv file para baixar um arquivo com as duas chaves e guarde-o em um local seguro no seu computador. Se você perder essa chave secreta, não terá como recuperá-la depois e precisará criar uma nova.

Após copiar os dados para o Airflow e salvar o arquivo .csv, clique em Done (Concluído). Agora você já tem tudo o que precisa para fazer a integração rodar!

chave
AKIAUGP5NU7WVAK7UGAE
secreto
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