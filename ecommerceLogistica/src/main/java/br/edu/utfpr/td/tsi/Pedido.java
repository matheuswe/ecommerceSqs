package br.edu.utfpr.td.tsi;

public class Pedido {

    private long codigo;
    private String produto;
    private int quantidade;
    private double valor;
    private String status;

    public long getCodigo() {
        return codigo;
    }

    public void setCodigo(long codigo) {
        this.codigo = codigo;
    }

    public String getProduto() {
        return produto;
    }

    public void setProduto(String produto) {
        this.produto = produto;
    }

    public int getQuantidade() {
        return quantidade;
    }

    public void setQuantidade(int quantidade) {
        this.quantidade = quantidade;
    }

    public double getValor() {
        return valor;
    }

    public void setValor(double valor) {
        this.valor = valor;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    @Override
    public String toString() {
        return "codigo: " + this.codigo + ", produto: " + this.produto + ", quantidade: " + this.quantidade
                + ", valor: " + this.valor + ", status: " + this.status;
    }

}