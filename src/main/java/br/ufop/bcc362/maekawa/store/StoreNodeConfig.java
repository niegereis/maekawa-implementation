package br.ufop.bcc362.maekawa.store;

import java.util.List;
import java.util.stream.IntStream;

/**
 * Parametros de um membro do Store. So guarda o palpite inicial (pid 0 na epoca 0): depois que o
 * StoreNode sobe, quem e primario e decidido em tempo de execucao pela eleicao por epoca (ver
 * StoreNode) e pode mudar quando o primario cai.
 *
 * @param pid       id do membro (0..n-1)
 * @param n         total de membros (3, para A1)
 * @param epoch     epoca inicial (sempre 0; a eleicao cuida do resto em tempo de execucao)
 * @param persistence persistencia local chamada antes de cada ACK
 * @param confirmAll  false: COMMITTED com quorum (2 de 3); true: exige todos os membros (3 de 3)
 */
public record StoreNodeConfig(int pid, int n, long epoch, Persistence persistence, boolean confirmAll) {
    public static StoreNodeConfig defaults(int pid, int n) {
        return new StoreNodeConfig(pid, n, 0, Persistence.NONE, false);
    }

    public StoreNodeConfig withPersistence(Persistence p) {
        return new StoreNodeConfig(pid, n, epoch, p, confirmAll);
    }

    public StoreNodeConfig withConfirmAll(boolean all) {
        return new StoreNodeConfig(pid, n, epoch, persistence, all);
    }

    public static String nodeName(int pid) {
        return "store-" + pid;
    }

    public static int pidOf(String name) {
        return Integer.parseInt(name.substring(name.lastIndexOf('-') + 1));
    }

    public String selfName() {
        return nodeName(pid);
    }

    public List<String> memberNames() {
        return IntStream.range(0, n).mapToObj(StoreNodeConfig::nodeName).toList();
    }

    /** Palpite inicial (pid 0): so vale antes da primeira eleicao. Ver StoreNode.isPrimary(). */
    public int primaryPid() {
        return 0;
    }

    /** Maioria, incluindo o proprio nó: 2 de 3 para N=3. */
    public int quorum() {
        return n / 2 + 1;
    }

    /** Quantos membros (incluindo o primario) precisam persistir antes de COMMITTED. */
    public int confirmNeeded() {
        return confirmAll ? n : quorum();
    }

    public String confirmMode() {
        return confirmAll ? "all" : "quorum";
    }
}
